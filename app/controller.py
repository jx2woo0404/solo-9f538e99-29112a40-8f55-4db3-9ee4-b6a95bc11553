"""ConfigMap 发版演练控制器（FastAPI）。

本地模拟的 K8s 语义：
- “ConfigMap”对象持久化在 DATA_DIR/configmap.json：uid + immutable 标记 + 键正文。
- 数据卷按对象分目录存放：DATA_DIR/objects/<uid>/<key>（另有 meta.json）。
  样例进程启动时挂到当时对象的目录，因此旧进程始终读原对象；
  新起的补位进程挂当前对象。旧对象目录在替换后保留在数据卷里。
- immutable=true 时普通发版（POST /configmap/publish）一律拒绝修改正文，
  与 K8s 一致：不可变 ConfigMap 的 data 不允许任何更新。
- 值班员可用【当前 UID + 两个键的完整正文】做一次“同名替换”：旧对象归档，
  新对象获得新 UID、保持不可变；替换本身不触发任何滚动重建——
  既有副本继续接单并读原对象，只有后续补位的新进程挂当前对象。
- 普通发版（POST /configmap/publish）仅在对象仍可变时可用，按正文差异滚动 subPath 组。

调度约束（换版期间）：
- 每个组始终至少有 1 个就绪进程接单（未就绪的新进程不进路由）。
- 全场存活进程数（含等待就绪的候选）<= 总期望副本数 + 1，即最多额外开一个。
- 就绪数 >= 2 的组换版时先杀一个旧进程再开候选（不占用全场的额外名额）；
  单副本组只能用那个额外名额起候选，名额被占时排队等待。
- 候选启动失败：释放名额，旧进程继续服务，可自动/手动重试。
- 只有当组内所有副本的【实读值】都等于新版文本时才上报完成。
"""
from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import os
import random
import signal
import subprocess
import sys
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

# ---------------------------------------------------------------- 常量与路径

APP_DIR = Path(__file__).resolve().parent
SAMPLE_APP = APP_DIR / "sample_app.py"

DATA_DIR = Path(os.environ.get("DATA_DIR", str(APP_DIR.parent / "data"))).resolve()
CM_FILE = DATA_DIR / "configmap.json"              # 当前 ConfigMap 对象
CM_HISTORY = DATA_DIR / "configmap.history.jsonl"  # 被同名替换下来的历史对象
OBJECTS_DIR = DATA_DIR / "objects"                 # 数据卷：每个对象一个目录
LEGACY_CM_DIR = DATA_DIR / "configmap"             # 旧版数据卷视图（仅用于迁移）
MOUNTS_DIR = DATA_DIR / "mounts"                   # subPath 逐进程快照目录
LOGS_DIR = DATA_DIR / "logs"                       # 样例进程 stdout/stderr
VERSION_FILE = DATA_DIR / "version.txt"
PIDS_FILE = DATA_DIR / "pids.json"
LOCK_FILE = DATA_DIR / "controller.lock"

PORT_BASE = int(os.environ.get("PORT_BASE", "9100"))
PORT_SPAN = 200
MAX_EXTRA = 1                 # 全场最多额外开的进程数（等待就绪的也算）
RETRY_BACKOFF = 6.0           # 候选失败后自动重试的间隔（秒）
TICK = 0.4                    # 调度引擎节拍（秒）

SEED_KEYS = {
    "greeting.txt": "hello v1",
    "features.txt": "feature=off v1",
}
REQUIRED_KEYS = tuple(SEED_KEYS)      # 同名替换必须完整提交这两个键

# 预置三个组：目录挂载组两台 + 两组 subPath（挂不同键，一组一台、一组两台）
GROUP_DEFS = {
    "dir-main": {"mode": "dir", "key": None, "replicas": int(os.environ.get("DIR_REPLICAS", "2"))},
    "sub-single": {"mode": "subpath", "key": "greeting.txt", "replicas": 1},
    "sub-pair": {"mode": "subpath", "key": "features.txt", "replicas": 2},
}


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")


def fp_of(text: str) -> str:
    return hashlib.sha1(text.encode()).hexdigest()


# ---------------------------------------------------------------- 状态

EVENTS: deque[dict] = deque(maxlen=300)


def event(msg: str) -> None:
    EVENTS.append({"ts": now_iso(), "msg": msg})
    print(f"[event] {msg}", flush=True)


class Member:
    """一个真实样例进程。"""

    def __init__(self, mid: str, proc: subprocess.Popen, port: int,
                 fingerprint: str | None, uid: str, immutable: bool):
        self.id = mid
        self.proc = proc
        self.port = port
        self.fingerprint = fingerprint      # 所挂键正文的哈希（dir 为 None）
        self.uid = uid                      # 启动时挂到的对象 UID
        self.immutable = immutable          # 启动时挂到的对象的 immutable 标记
        self.state = "starting"             # starting | ready | terminating
        self.started_at = time.monotonic()
        self.terminating_since: float | None = None

    def alive(self) -> bool:
        """是否占用全场进程名额（等待就绪的也算）。"""
        return self.state in ("starting", "ready")

    def view(self) -> dict:
        return {
            "id": self.id,
            "pid": self.proc.pid,
            "port": self.port,
            "state": self.state,
            "fingerprint": (self.fingerprint or "")[:8] or None,
            "mounted_uid": self.uid,
            "mounted_immutable": self.immutable,
            "age_seconds": round(time.monotonic() - self.started_at, 1),
        }


class Group:
    def __init__(self, name: str, mode: str, key: str | None, replicas: int):
        self.name = name
        self.mode = mode                    # dir | subpath
        self.key = key                      # subpath 组所挂的键
        self.replicas = replicas
        self.members: list[Member] = []
        # 换版目标（subpath 组）；None 表示当前没有在进行换版
        self.target_fp: str | None = None
        self.target_text: str | None = None
        self.target_uid: str | None = None
        self.chaos = {"delay": 0.0, "fail": False}   # 本次换版注入的演练参数
        self.retry_at: float | None = None
        self.attempts = 0
        self.status = "current"             # current|rolling|waiting_ready|waiting_slot|retry_pending
        self.last_rollout: dict | None = None

    def ready(self) -> list[Member]:
        return [m for m in self.members if m.state == "ready"]

    def starting(self) -> list[Member]:
        return [m for m in self.members if m.state == "starting"]

    def alive_count(self) -> int:
        return sum(1 for m in self.members if m.alive())

    def view(self) -> dict:
        return {
            "name": self.name,
            "mode": self.mode,
            "mount_key": self.key,
            "desired": self.replicas,
            "running": self.alive_count(),
            "ready": len(self.ready()),
            "status": self.status,
            "attempts": self.attempts,
            "members": [m.view() for m in self.members],
            "last_rollout": self.last_rollout,
        }


GROUPS: dict[str, Group] = {
    name: Group(name, d["mode"], d["key"], d["replicas"]) for name, d in GROUP_DEFS.items()
}
USED_PORTS: set[int] = set()
STATE_LOCK = asyncio.Lock()
HTTP = httpx.AsyncClient(timeout=1.5)
_counter = 0
LOCK_HANDLE = None


def total_desired() -> int:
    return sum(g.replicas for g in GROUPS.values())


def total_alive() -> int:
    return sum(g.alive_count() for g in GROUPS.values())


# ---------------------------------------------------------------- ConfigMap 对象

class ConfigMapState:
    """一个 ConfigMap 对象。uid 在创建/同名替换时新生成；immutable 默认为真。"""

    def __init__(self, uid: str, immutable: bool, data: dict[str, str]):
        self.uid = uid
        self.immutable = immutable
        self.data = dict(data)

    def to_json(self) -> dict:
        return {"uid": self.uid, "immutable": self.immutable, "data": self.data}

    def key_text(self, key: str) -> str:
        if key not in self.data:
            raise KeyError(key)
        return self.data[key]


# uid -> 对象（当前对象 + 历史对象），供试发请求核对“实挂对象”的正文
OBJECTS: dict[str, ConfigMapState] = {}


def new_uid() -> str:
    return str(uuid.uuid4())


def object_dir(uid: str) -> Path:
    """数据卷里该对象的目录；替换后旧目录保留，旧进程继续读。"""
    return OBJECTS_DIR / uid


def _read_json(path: Path) -> dict:
    try:
        return json.loads(path.read_text())
    except Exception:
        return {}


def load_history() -> None:
    try:
        lines = CM_HISTORY.read_text().splitlines()
    except FileNotFoundError:
        return
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
            uid = rec["uid"]
            data = {k: str(v) for k, v in rec["data"].items()}
            OBJECTS[uid] = ConfigMapState(uid, bool(rec.get("immutable", True)), data)
        except Exception:
            continue


def load_objects_from_disk() -> None:
    """启动时登记数据卷里所有对象目录（含被替换下来的旧对象），
    这样重启后仍能按 UID 解释各副本实际挂载的正文。"""
    if not OBJECTS_DIR.is_dir():
        return
    for d in OBJECTS_DIR.iterdir():
        if not d.is_dir() or d.name in OBJECTS:
            continue
        meta = _read_json(d / "meta.json")
        uid = meta.get("uid") or d.name
        try:
            data = {p.name: p.read_text() for p in sorted(d.iterdir())
                    if p.is_file() and not p.name.startswith(".") and p.name != "meta.json"}
        except OSError:
            continue
        OBJECTS[uid] = ConfigMapState(uid, bool(meta.get("immutable", True)), data)


def load_configmap() -> ConfigMapState:
    """加载当前对象；兼容只有旧版 CM_DIR 的数据卷（升级时生成新 UID 并落盘）。"""
    obj = _read_json(CM_FILE)
    if obj.get("uid") and isinstance(obj.get("data"), dict):
        return ConfigMapState(obj["uid"], bool(obj.get("immutable", True)),
                              {k: str(v) for k, v in obj["data"].items()})
    data = dict(SEED_KEYS)
    if LEGACY_CM_DIR.is_dir():
        on_disk = {p.name: p.read_text() for p in sorted(LEGACY_CM_DIR.iterdir()) if p.is_file()}
        if on_disk:
            data = on_disk
    # 全新数据卷初始为可变；随后在 /docs 调 POST /configmap/immutable 把它设为不可变
    # （K8s 语义：immutable 只能 false→true，设置后普通发版一律 409）。
    cm = ConfigMapState(new_uid(), False, data)
    save_configmap(cm)
    materialize_object(cm)
    event(f"[configmap] 初始化对象 uid={cm.uid} immutable={cm.immutable}")
    return cm


def save_configmap(cm: ConfigMapState) -> None:
    """原子落盘：临时文件 + fsync + rename，重启后仍能查到 UID/正文/不可变状态。"""
    CM_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = CM_FILE.with_name(f".{CM_FILE.name}.tmp-{os.getpid()}")
    with open(tmp, "w") as f:
        json.dump(cm.to_json(), f, ensure_ascii=False, indent=2, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, CM_FILE)


def atomic_write_key(path: Path, text: str) -> None:
    """写对象目录里的键文件：临时文件 + rename。"""
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}")
    tmp.write_text(text)
    os.replace(tmp, path)


def materialize_object(cm: ConfigMapState) -> None:
    """把对象写到数据卷目录 objects/<uid>/（含 meta.json）。

    已存在的其它对象目录不动，保证旧进程继续从数据卷读原对象。
    """
    d = object_dir(cm.uid)
    d.mkdir(parents=True, exist_ok=True)
    for key, text in cm.data.items():
        atomic_write_key(d / key, text)
    meta_tmp = d / f".meta.json.tmp-{os.getpid()}"
    meta_tmp.write_text(json.dumps(
        {"uid": cm.uid, "immutable": cm.immutable}, ensure_ascii=False))
    os.replace(meta_tmp, d / "meta.json")


def archive_object(cm: ConfigMapState, action: str) -> None:
    """替换后把旧对象写入历史（追加落盘），并登记到 OBJECTS。"""
    rec = {"archived_at": now_iso(), "action": action, **cm.to_json()}
    with open(CM_HISTORY, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n")
        f.flush()
        os.fsync(f.fileno())
    OBJECTS[cm.uid] = cm


def load_version() -> int:
    try:
        return int(VERSION_FILE.read_text().strip())
    except Exception:
        return 1


def save_version(v: int) -> None:
    VERSION_FILE.write_text(str(v))


VERSION = load_version()
load_history()
CONFIGMAP = load_configmap()
OBJECTS[CONFIGMAP.uid] = CONFIGMAP
load_objects_from_disk()

# ---------------------------------------------------------------- 进程管理


def alloc_port() -> int:
    for p in range(PORT_BASE, PORT_BASE + PORT_SPAN):
        if p not in USED_PORTS:
            USED_PORTS.add(p)
            return p
    raise RuntimeError("no free port")


def release_port(port: int) -> None:
    USED_PORTS.discard(port)


def spawn_member(g: Group, cm: ConfigMapState | None = None,
                 text_override: str | None = None) -> Member:
    """起一个真实样例进程，挂到当前对象（subPath 组生成私有快照）。

    text_override 只用于显式滚动换版：把候选钉在发版目标正文；
    普通补位不传它，直接挂当前对象。本函数不修改组的目标状态。
    """
    global _counter
    if cm is None:
        cm = CONFIGMAP
    _counter += 1
    mid = f"{g.name}-{_counter}"
    port = alloc_port()
    env = dict(os.environ)
    env.update({
        "MODE": g.mode,
        "GROUP": g.name,
        "PROC_ID": mid,
        "PORT": str(port),
        "READY_DELAY": str(g.chaos["delay"]),
        "FAIL_START": "1" if g.chaos["fail"] else "0",
        "CM_UID": cm.uid,
        "CM_IMMUTABLE": "1" if cm.immutable else "0",
    })
    fingerprint = None
    if g.mode == "dir":
        # 目录挂载：进程指向该对象在数据卷里的目录，之后即使替换了对象，
        # 旧进程仍读原目录；补位进程才挂当前对象的新目录。
        env["MOUNT_DIR"] = str(object_dir(cm.uid))
    else:
        # subPath：把发版目标（或当前对象）的键正文复制成该进程私有的挂载文件，
        # 之后对象再变，本进程仍读这份快照（绑定挂载不随 ConfigMap 更新）。
        text = text_override if text_override is not None else cm.key_text(g.key)
        snap = MOUNTS_DIR / mid
        snap.mkdir(parents=True, exist_ok=True)
        (snap / g.key).write_text(text)
        (snap / "meta.json").write_text(json.dumps(
            {"uid": cm.uid, "immutable": cm.immutable, "key": g.key}, ensure_ascii=False))
        env["KEY"] = g.key
        env["MOUNT_FILE"] = str(snap / g.key)
        env["META_FILE"] = str(snap / "meta.json")
        fingerprint = fp_of(text)
    if g.chaos["fail"]:
        # fail 只注入一次：本次候选失败后，重试的候选正常启动。
        g.chaos["fail"] = False
        event(f"[{g.name}] candidate {mid} 注入启动失败（一次性）")
    log = open(LOGS_DIR / f"{mid}.log", "ab")
    proc = subprocess.Popen(
        [sys.executable, str(SAMPLE_APP)],
        env=env, cwd=str(APP_DIR), stdout=log, stderr=log,
    )
    m = Member(mid, proc, port, fingerprint, cm.uid, cm.immutable)
    g.members.append(m)
    pids = read_pids()
    pids[mid] = proc.pid
    PIDS_FILE.write_text(json.dumps(pids))
    event(f"[{g.name}] 启动进程 {mid} pid={proc.pid} port={port} "
          f"fp={(fingerprint or '')[:8] or '-'} mounted_uid={cm.uid[:8]} "
          f"immutable={cm.immutable} delay={env['READY_DELAY']}s")
    return m


def terminate_member(g: Group, m: Member, reason: str) -> None:
    m.state = "terminating"
    m.terminating_since = time.monotonic()
    try:
        m.proc.terminate()
    except ProcessLookupError:
        pass
    event(f"[{g.name}] 终止进程 {m.id} pid={m.proc.pid}（{reason}）")


def read_pids() -> dict:
    try:
        return json.loads(PIDS_FILE.read_text())
    except Exception:
        return {}


# ---------------------------------------------------------------- 调度引擎

async def poll_health(m: Member) -> bool:
    try:
        r = await HTTP.get(f"http://127.0.0.1:{m.port}/healthz")
        return r.status_code == 200
    except httpx.HTTPError:
        return False


async def verify_group(g: Group) -> bool:
    """完成判定：组内每个副本的实读值都必须等于新版正文。"""
    if g.mode != "subpath" or g.target_text is None:
        return True
    for m in g.ready():
        try:
            r = await HTTP.get(f"http://127.0.0.1:{m.port}/serve")
            if r.json()["values"].get(g.key) != g.target_text:
                return False
        except httpx.HTTPError:
            return False
    return True


def complete_rollout(g: Group) -> None:
    g.status = "current"
    g.last_rollout = {
        "version": VERSION,
        "uid": g.target_uid or CONFIGMAP.uid,
        "finished_at": now_iso(),
        "attempts": g.attempts + 1,
        "result": "complete（所有副本实读值均符合新版）",
    }
    g.target_fp = None
    g.target_text = None
    g.target_uid = None
    g.chaos = {"delay": 0.0, "fail": False}
    g.retry_at = None
    g.attempts = 0
    event(f"[{g.name}] 换版完成：{len(g.ready())} 个副本实读值均符合 v{VERSION}")


async def engine_step() -> None:
    now = time.monotonic()

    # 1) 收割已退出的进程
    for g in GROUPS.values():
        for m in list(g.members):
            rc = m.proc.poll()
            if m.state == "terminating":
                if rc is not None:
                    g.members.remove(m)
                    release_port(m.port)
                elif now - (m.terminating_since or now) > 5:
                    m.proc.kill()
                continue
            if rc is None:
                continue
            g.members.remove(m)
            release_port(m.port)
            pids = read_pids()
            pids.pop(m.id, None)
            PIDS_FILE.write_text(json.dumps(pids))
            if m.state == "starting":
                if g.mode == "subpath" and g.target_fp is not None:
                    # 换版候选启动失败：释放名额，旧进程仍在服务，稍后重试。
                    g.attempts += 1
                    g.retry_at = now + RETRY_BACKOFF
                    g.status = "retry_pending"
                    event(f"[{g.name}] 候选 {m.id} 启动失败(rc={rc})，名额已释放，"
                          f"{RETRY_BACKOFF:.0f}s 后自动重试（或手动 POST /groups/{g.name}/retry）")
                else:
                    # 补位候选启动失败（目录组 / 无换版目标的 subPath 组）：
                    # 不进入换版重试队列，下一拍按缺员直接重新补位。
                    event(f"[{g.name}] 补位进程 {m.id} 启动失败(rc={rc})，下一拍重新补位")
            else:
                event(f"[{g.name}] 就绪进程 {m.id} 意外退出(rc={rc})，将补位"
                      "（补位进程挂当前对象，其余副本不动）")

    # 2) 轮询候选的就绪探针
    for g in GROUPS.values():
        for m in list(g.members):
            if m.state != "starting":
                continue
            if await poll_health(m):
                m.state = "ready"
                event(f"[{g.name}] 候选 {m.id} 就绪")
                ready = g.ready()
                if len(ready) > g.replicas:
                    # surge 换版（单副本组）：候选就绪后退役旧进程，就绪数不掉。
                    stale = [x for x in ready if x.fingerprint != g.target_fp]
                    if stale:
                        terminate_member(g, stale[0], "候选已就绪，退役旧进程")

    # 3) 推进各组换版
    alive = total_alive()
    budget = total_desired() + MAX_EXTRA
    for g in GROUPS.values():
        if g.retry_at is not None:
            if now < g.retry_at:
                g.status = "retry_pending"
                continue
            g.retry_at = None
            event(f"[{g.name}] 重试换版")

        if g.mode == "dir" or g.target_fp is None:
            # 目录挂载组（或 subPath 组没有显式换版目标）从不滚动，
            # 只在进程缺失时补位；补位进程挂当前对象，其余副本不动。
            if g.mode == "subpath" and g.alive_count() >= g.replicas:
                continue
            if g.alive_count() < g.replicas and not g.starting():
                if alive < budget:
                    spawn_member(g)
                    alive += 1
                    event(f"[{g.name}] 补位进程挂当前对象 uid={CONFIGMAP.uid[:8]}")
            continue

        if g.starting():
            g.status = "waiting_ready"
            continue

        ready = g.ready()
        stale = [m for m in ready if m.fingerprint != g.target_fp]
        deficit = g.replicas - len(ready)
        if not stale and deficit <= 0:
            if await verify_group(g):
                complete_rollout(g)
            continue

        # 需要开候选。就绪数 >= 2 的组先杀一个旧的再开（不占用全场额外名额）；
        # 否则（单副本组）必须占用全场唯一的名额，被占时只能等。
        if stale and len(ready) >= 2:
            terminate_member(g, stale[0], "先杀旧进程腾位（组内仍留有就绪进程）")
            spawn_member(g, text_override=g.target_text)  # alive 不变
            g.status = "rolling"
        elif alive < budget:
            spawn_member(g, text_override=g.target_text)
            alive += 1
            g.status = "rolling"
        else:
            g.status = "waiting_slot"


async def engine_loop() -> None:
    while True:
        try:
            async with STATE_LOCK:
                await engine_step()
        except Exception as exc:  # 引擎不能停
            event(f"engine error: {exc!r}")
        await asyncio.sleep(TICK)


# ---------------------------------------------------------------- 启动 / 关停

def acquire_lock() -> None:
    """同一数据卷只允许一个控制器；残留进程清理依赖这个独占锁。"""
    global LOCK_HANDLE
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    LOCK_HANDLE = open(LOCK_FILE, "w")
    try:
        fcntl.flock(LOCK_HANDLE, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        raise RuntimeError(f"数据卷 {DATA_DIR} 已被另一个控制器占用")
    LOCK_HANDLE.write(str(os.getpid()))
    LOCK_HANDLE.flush()


def _is_sample_process(pid: int) -> bool:
    """确认 pid 确实是本项目的样例进程，避免误杀复用了 pid 的无关进程。"""
    try:
        cmdline = Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ")
        return b"sample_app.py" in cmdline
    except OSError:
        return False


def seed_and_cleanup() -> None:
    OBJECTS_DIR.mkdir(parents=True, exist_ok=True)
    MOUNTS_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    materialize_object(CONFIGMAP)
    # 清理上次运行残留的样例进程与快照；回到“所有进程都挂当前对象”的状态。
    stale = read_pids()
    for pid in stale.values():
        try:
            if _is_sample_process(pid):
                os.kill(pid, signal.SIGTERM)
        except OSError:
            pass
    deadline = time.monotonic() + 3.0
    while stale and time.monotonic() < deadline:
        alive = [pid for pid in stale.values() if _is_sample_process(pid)]
        if not alive:
            break
        time.sleep(0.1)
    PIDS_FILE.write_text("{}")
    for child in MOUNTS_DIR.iterdir():
        if child.is_dir():
            for f in child.iterdir():
                f.unlink()
            child.rmdir()


@asynccontextmanager
async def lifespan(app: FastAPI):
    acquire_lock()
    seed_and_cleanup()
    event(f"数据卷={DATA_DIR} 版本=v{VERSION} 总副本={total_desired()} 额外名额上限=+{MAX_EXTRA} "
          f"当前对象 uid={CONFIGMAP.uid} immutable={CONFIGMAP.immutable}")
    async with STATE_LOCK:
        for g in GROUPS.values():
            for _ in range(g.replicas):
                spawn_member(g)   # 启动时所有进程都挂当前对象
        for g in GROUPS.values():
            g.status = "current"
    engine = asyncio.create_task(engine_loop())
    yield
    engine.cancel()
    for g in GROUPS.values():
        for m in g.members:
            try:
                m.proc.terminate()
            except ProcessLookupError:
                pass
    await HTTP.aclose()
    try:
        LOCK_HANDLE.close()
    except Exception:
        pass


app = FastAPI(
    title="ConfigMap 发版演练",
    version=str(VERSION),
    description="ConfigMap 默认不可变：普通发版拒绝修改；值班员按当前 UID 同名替换。"
                "目录挂载组原有副本继续读原对象，补位进程挂当前对象；"
                "subPath 仅在所挂键正文变更时重建。全场换版最多额外开一个进程。",
    lifespan=lifespan,
)

# ---------------------------------------------------------------- API


class GroupOptions(BaseModel):
    delay_ready_seconds: float | None = Field(None, description="覆盖该组候选的暂缓就绪秒数")
    fail_start: bool | None = Field(None, description="覆盖该组首个候选是否启动失败（一次性）")


class PublishRequest(BaseModel):
    changes: dict[str, str] = Field(..., description="要修改的现有键 -> 新文本（只允许改现有键）")
    delay_ready_seconds: float = Field(0, description="本次发版所有候选统一暂缓就绪的秒数")
    fail_start: bool = Field(False, description="让每个受影响组的首个候选启动失败（一次性）")
    group_options: dict[str, GroupOptions] = Field(default_factory=dict,
                                                   description="按组覆盖 delay/fail")


class ReplaceRequest(BaseModel):
    model_config = {"extra": "forbid"}
    current_uid: str = Field(..., description="当前对象的 UID；与现状不符返回 409，当前对象不变")
    data: dict[str, str] = Field(..., description="完整提交两个键：greeting.txt / features.txt")
    immutable: bool = Field(True, description="必须为 true：替换生成的新对象保持不可变")


def cm_view(cm: ConfigMapState) -> dict:
    return {
        "uid": cm.uid,
        "immutable": cm.immutable,
        "generation": VERSION,
        "object_dir": str(object_dir(cm.uid)),
        "keys": cm.data,
    }


def trigger_rollouts(changed: dict[str, str], req: PublishRequest) -> list[str]:
    """普通（可变对象）发版：按正文差异给 subPath 组设置换版目标；dir 组无需重建。"""
    triggered = []
    for g in GROUPS.values():
        if g.mode != "subpath" or g.key not in changed:
            continue
        opt = req.group_options.get(g.name, GroupOptions())
        g.target_text = changed[g.key]
        g.target_fp = fp_of(g.target_text)
        g.target_uid = CONFIGMAP.uid
        g.chaos = {
            "delay": opt.delay_ready_seconds
                     if opt.delay_ready_seconds is not None else req.delay_ready_seconds,
            "fail": opt.fail_start if opt.fail_start is not None else req.fail_start,
        }
        g.retry_at = None
        g.attempts = 0
        g.status = "rolling"
        triggered.append(g.name)
        event(f"[{g.name}] 键 {g.key} 正文变更 -> 开始换版到 v{VERSION} "
              f"(uid={CONFIGMAP.uid[:8]} delay={g.chaos['delay']}s fail_once={g.chaos['fail']})")
    return triggered


@app.get("/configmap")
def get_configmap():
    return cm_view(CONFIGMAP)


class ImmutableRequest(BaseModel):
    immutable: bool = Field(True, description="true=设为不可变（只能从 false→true，不可回退）")


@app.post("/configmap/immutable")
async def set_immutable(req: ImmutableRequest):
    """把当前对象设为不可变（K8s 语义：immutable 只能 false→true，不可再改回）。

    设为不可变后，普通发版会被拒绝；要更新只能走同名替换。
    """
    global CONFIGMAP, VERSION
    async with STATE_LOCK:
        if CONFIGMAP.immutable == req.immutable:
            return {"uid": CONFIGMAP.uid, "immutable": CONFIGMAP.immutable,
                    "changed": False, "note": "状态已是目标值"}
        if CONFIGMAP.immutable and not req.immutable:
            raise HTTPException(409, {
                "message": "不可变 ConfigMap 不能改回可变（K8s 不允许）",
                "current_uid": CONFIGMAP.uid,
            })
        new_cm = ConfigMapState(CONFIGMAP.uid, True, CONFIGMAP.data)
        try:
            save_configmap(new_cm)
            materialize_object(new_cm)
        except Exception as exc:
            raise HTTPException(500, {"message": "写入失败，当前对象未改动",
                                      "error": repr(exc)})
        CONFIGMAP = new_cm
        OBJECTS[new_cm.uid] = new_cm
        VERSION += 1
        save_version(VERSION)
        event(f"[configmap] 对象 uid={CONFIGMAP.uid[:8]} 已设为不可变；普通发版将返回 409")
        return {"uid": CONFIGMAP.uid, "immutable": True, "changed": True,
                "version": VERSION,
                "note": "普通发版已被禁用；更新请走 POST /configmap/replace"}


@app.get("/configmap/metrics")
def get_metrics():
    """不可变状态一览：普通发版是否会被拒绝。"""
    return {
        "object_uid": CONFIGMAP.uid,
        "immutable": CONFIGMAP.immutable,
        "ordinary_publish_rejected": CONFIGMAP.immutable,
        "ordinary_publish_code": 409 if CONFIGMAP.immutable else 200,
    }


@app.get("/configmap/objects")
def get_objects():
    """当前对象 + 被替换下来的历史对象（可用于按 UID 核对正文）。"""
    return {"current_uid": CONFIGMAP.uid,
            "objects": {uid: cm.to_json() for uid, cm in OBJECTS.items()}}


@app.get("/configmap/objects/{uid}")
def get_object(uid: str):
    cm = OBJECTS.get(uid)
    if not cm:
        raise HTTPException(404, f"未知对象 UID {uid}")
    return {"uid": cm.uid, "immutable": cm.immutable, "data": cm.data,
            "is_current": uid == CONFIGMAP.uid, "object_dir": str(object_dir(uid))}


@app.get("/configmap/history")
def get_history():
    records = []
    try:
        for line in CM_HISTORY.read_text().splitlines():
            line = line.strip()
            if line:
                records.append(json.loads(line))
    except FileNotFoundError:
        pass
    return {"archive": records, "current_uid": CONFIGMAP.uid}


@app.post("/configmap/publish")
async def publish(req: PublishRequest):
    """普通发版。当前对象不可变时一律拒绝（K8s 语义：immutable 的 data 不可更新）。"""
    global CONFIGMAP, VERSION
    async with STATE_LOCK:
        if CONFIGMAP.immutable:
            raise HTTPException(409, {
                "message": "ConfigMap 已设为不可变，普通发版被拒绝；当前对象未改动",
                "current_uid": CONFIGMAP.uid,
                "immutable": True,
                "hint": "值班员请提交 current_uid + 两个键完整正文走 POST /configmap/replace",
            })
        if not req.changes:
            raise HTTPException(400, "changes 不能为空")
        existing = set(CONFIGMAP.data)
        unknown = [k for k in req.changes if k not in existing or "/" in k or ".." in k]
        if unknown:
            raise HTTPException(400, f"只允许修改现有键，未知键: {unknown}")
        changed = {k: v for k, v in req.changes.items() if CONFIGMAP.key_text(k) != v}
        if not changed:
            return {"version": VERSION, "changed": {}, "triggered": [],
                    "note": "文本没有实际变化，未触发任何重建"}
        new_data = dict(CONFIGMAP.data)
        new_data.update(changed)
        # 可变对象：原地更新，UID 不变。
        new_cm = ConfigMapState(CONFIGMAP.uid, False, new_data)
        try:
            save_configmap(new_cm)
            materialize_object(new_cm)
        except Exception as exc:
            event(f"发版写入失败：{exc!r}；当前对象保持 uid={CONFIGMAP.uid[:8]}")
            raise HTTPException(500, {"message": "写入失败，当前对象未改动", "error": repr(exc)})
        CONFIGMAP = new_cm
        OBJECTS[new_cm.uid] = new_cm
        VERSION += 1
        save_version(VERSION)
        triggered = trigger_rollouts(changed, req)
        event(f"发版 v{VERSION}：uid={CONFIGMAP.uid[:8]} 变更键={sorted(changed)} "
              f"触发组={triggered}；目录挂载组原进程直接读已更新对象")
        return {"version": VERSION, "uid": CONFIGMAP.uid, "changed": changed,
                "triggered": triggered,
                "note": "dir-main 不重建；触发的 subPath 组开始滚动换版"}


@app.post("/configmap/replace")
async def replace_configmap(req: ReplaceRequest):
    """同名替换：校验当前 UID → 原子写入新对象（新 UID）→ 归档旧对象。

    - UID 不符：409，当前对象保持不变。
    - 任一写入步骤失败：500，当前对象保持不变。
    - 不触发滚动重建：目录挂载组与 subPath 组的既有副本全部继续接单、读原对象；
      只有后续新起（补位）的进程才挂当前对象。
    """
    global CONFIGMAP, VERSION
    async with STATE_LOCK:
        if req.current_uid != CONFIGMAP.uid:
            raise HTTPException(409, {
                "message": "current_uid 与当前对象不符，拒绝替换；当前对象未改动",
                "expected_uid": CONFIGMAP.uid,
                "submitted_uid": req.current_uid,
            })
        if req.immutable is not True:
            raise HTTPException(400, "同名替换生成的新对象必须不可变（immutable 只能是 true）")
        missing = [k for k in REQUIRED_KEYS if k not in req.data]
        extra = [k for k in req.data if k not in REQUIRED_KEYS]
        if missing or extra:
            raise HTTPException(400, {
                "message": "必须完整提交两个键的正文，且不能含其它键",
                "required_keys": list(REQUIRED_KEYS),
                "missing": missing, "unexpected": extra,
            })
        old = CONFIGMAP
        changed = {k: v for k, v in req.data.items() if old.key_text(k) != v}
        new_cm = ConfigMapState(new_uid(), req.immutable, req.data)
        tmp = CM_FILE.with_name(f".{CM_FILE.name}.replace-{os.getpid()}")
        try:
            # 1) 先把新对象完整写到临时文件（fsync）
            with open(tmp, "w") as f:
                json.dump(new_cm.to_json(), f, ensure_ascii=False, indent=2, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            # 2) 数据卷里先落好新对象目录（旧目录保留给旧进程读）
            materialize_object(new_cm)
            # 3) 原子切换当前对象指针
            os.replace(tmp, CM_FILE)
        except Exception as exc:
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
            # 新 UID 的对象目录若已部分写出，清掉，避免重启时被当成有效历史对象。
            try:
                nd = object_dir(new_cm.uid)
                if nd.is_dir():
                    for f in nd.iterdir():
                        f.unlink()
                    nd.rmdir()
            except OSError:
                pass
            event(f"[configmap] 同名替换写入失败：{exc!r}；当前对象保持 uid={old.uid[:8]}")
            raise HTTPException(500, {
                "message": "新对象写入失败，当前对象未改动",
                "current_uid": old.uid,
                "error": repr(exc),
            })
        # 4) 指针已切换，旧对象归档到历史（失败不影响替换，内存里仍可查）
        try:
            archive_object(old, action="replace")
        except Exception as exc:
            event(f"[configmap] 旧对象归档失败（不影响替换）：{exc!r}")
            OBJECTS.setdefault(old.uid, old)
        CONFIGMAP = new_cm
        OBJECTS[new_cm.uid] = new_cm
        VERSION += 1
        try:
            save_version(VERSION)          # 版本号只是展示元数据，失败不影响已切换的对象
        except Exception as exc:
            event(f"版本号写入失败（不影响替换）：{exc!r}")
        event(f"同名替换完成 v{VERSION}：旧 uid={old.uid[:8]} -> 新 uid={new_cm.uid[:8]} "
              f"immutable={new_cm.immutable} 正文变更键={sorted(changed)}；不触发滚动重建")
        return {
            "version": VERSION,
            "previous_uid": old.uid,
            "uid": new_cm.uid,
            "immutable": new_cm.immutable,
            "changed": changed,
            "triggered": [],
            "archived": True,
            "note": "同名替换不触发滚动重建；原有副本继续接单并读原对象，"
                    "后续补位进程挂当前对象",
            "mounted_objects": {
                g.name: sorted({m.uid for m in g.members if m.alive()})
                for g in GROUPS.values()
            },
        }


@app.get("/groups")
async def get_groups():
    """各组运行/就绪进程数、成员实际挂载的 UID，以及全场名额占用。"""
    async with STATE_LOCK:
        alive = total_alive()
        return {
            "total_desired": total_desired(),
            "alive_including_starting": alive,
            "extra": alive - total_desired(),
            "max_extra_allowed": MAX_EXTRA,
            "current_uid": CONFIGMAP.uid,
            "groups": {name: g.view() for name, g in GROUPS.items()},
        }


@app.post("/groups/{name}/call")
async def call_group(name: str, member: str | None = None):
    """向组内指定（或随机）【就绪】进程发请求。

    返回实际接单进程、它实际挂到的对象 UID/immutable，以及它读到的正文。
    """
    g = GROUPS.get(name)
    if not g:
        raise HTTPException(404, f"未知组 {name}（可选：{list(GROUPS)}）")
    ready = g.ready()
    if member:
        ready = [m for m in ready if m.id == member]
        if not ready:
            raise HTTPException(404, f"组 {name} 没有就绪成员 {member}")
    if not ready:
        raise HTTPException(503, f"组 {name} 当前没有就绪进程")
    m = random.choice(ready)
    try:
        r = await HTTP.get(f"http://127.0.0.1:{m.port}/serve")
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"接单进程不可达: {exc!r}")
    data = r.json()
    values = data["values"]
    mounted_uid = data.get("cm_uid")
    mounted = OBJECTS.get(mounted_uid)
    if g.mode == "dir":
        matches_current = values == CONFIGMAP.data
        matches_target = matches_current
        matches_mount = bool(mounted) and values == mounted.data
    else:
        key = g.key
        target_text = g.target_text if g.target_text is not None else CONFIGMAP.data.get(key)
        matches_current = values.get(key) == CONFIGMAP.data.get(key)
        matches_target = values.get(key) == target_text
        matches_mount = bool(mounted) and values.get(key) == mounted.data.get(key)
    return {
        "group": name,
        "served_by": {
            "id": m.id,
            "pid": data["pid"],
            "port": m.port,
            "fingerprint": (m.fingerprint or "")[:8] or None,
            "mounted_uid": mounted_uid,
            "mounted_immutable": data.get("cm_immutable"),
        },
        "values_read_by_process": values,
        "current_object_uid": CONFIGMAP.uid,
        "reading_current_object": mounted_uid == CONFIGMAP.uid,
        "values_match_mounted_object": matches_mount,
        "matches_current_object": matches_current,
        "matches_target": matches_target,
    }


@app.post("/groups/{name}/members/{member_id}/kill")
async def kill_member(name: str, member_id: str):
    """人工停掉一台副本（演练补位）：目录组会按当前对象补位。"""
    g = GROUPS.get(name)
    if not g:
        raise HTTPException(404, f"未知组 {name}")
    async with STATE_LOCK:
        target = next((m for m in g.ready() if m.id == member_id), None)
        if not target:
            raise HTTPException(404, f"组 {name} 没有就绪成员 {member_id}")
        terminate_member(g, target, "人工停掉（演练补位）")
        return {"ok": True, "group": name, "killed": member_id,
                "pid": target.proc.pid, "status": g.status}


@app.post("/groups/{name}/retry")
async def retry_group(name: str):
    """候选失败释放名额后，立即重试换版（不等自动退避）。"""
    g = GROUPS.get(name)
    if not g:
        raise HTTPException(404, f"未知组 {name}")
    async with STATE_LOCK:
        if g.target_fp is None:
            raise HTTPException(409, f"组 {name} 没有待重试的换版")
        g.retry_at = None
        event(f"[{g.name}] 手动触发重试")
        return {"ok": True, "group": name, "status": g.status}


@app.get("/rollouts")
async def get_rollouts():
    """各组换版状态。只有所有副本实读值符合新版，状态才会回到 current 并记录完成。"""
    async with STATE_LOCK:
        return {name: {"status": g.status, "attempts": g.attempts,
                       "last_rollout": g.last_rollout} for name, g in GROUPS.items()}


@app.get("/events")
def get_events():
    return {"events": list(EVENTS)[-80:]}
