"""真实 HTTP 样例进程：模拟挂了 ConfigMap 的业务容器。

两种挂载模式（环境变量 MODE）：
- dir     : 挂载对象在数据卷里的目录（MOUNT_DIR），每次请求实时读目录里的文件。
            对应 K8s 目录挂载：同一对象更新后原进程就能读到新文件；
            但同名替换会生成新对象目录，旧进程仍读原目录。
- subpath : 只挂一个文件（MOUNT_FILE），该文件是控制器在进程启动时
            生成的逐进程快照。对应 K8s subPath：绑定挂载不随 ConfigMap
            更新，进程不重建就一直读到旧内容。

对象元数据：/serve 返回实际挂到的对象 UID 与 immutable 标记
（dir 取启动时的 CM_UID；subpath 取启动时写入快照的 META_FILE）。

就绪与故障演练（环境变量）：
- READY_DELAY : 进程启动后多少秒 healthz 才返回 200（暂缓候选就绪）。
- FAIL_START=1: 进程启动后不久直接退出（候选启动失败）。
"""
import json
import os
import sys
import time
from pathlib import Path

from fastapi import FastAPI, Response
import uvicorn

MODE = os.environ.get("MODE", "dir")
GROUP = os.environ.get("GROUP", "unknown")
PROC_ID = os.environ.get("PROC_ID", "unknown")
PORT = int(os.environ.get("PORT", "9100"))
KEY = os.environ.get("KEY", "")
MOUNT_DIR = os.environ.get("MOUNT_DIR", "")
MOUNT_FILE = os.environ.get("MOUNT_FILE", "")
META_FILE = os.environ.get("META_FILE", "")
CM_UID = os.environ.get("CM_UID", "")
CM_IMMUTABLE = os.environ.get("CM_IMMUTABLE", "0") == "1"
READY_DELAY = float(os.environ.get("READY_DELAY", "0"))
FAIL_START = os.environ.get("FAIL_START", "0") == "1"

STARTED = time.monotonic()

if FAIL_START:
    # 模拟候选进程启动失败：稍微存活片刻后非零退出。
    time.sleep(0.5)
    print(f"[{PROC_ID}] simulated start failure, exiting", flush=True)
    sys.exit(1)

app = FastAPI(title=f"sample-{PROC_ID}")


def mount_meta() -> dict:
    """本进程实际挂到的对象：subpath 读快照元数据，dir 取启动时环境变量。"""
    if MODE == "dir":
        return {"uid": CM_UID, "immutable": CM_IMMUTABLE}
    try:
        meta = json.loads(Path(META_FILE).read_text())
        return {"uid": meta.get("uid", CM_UID),
                "immutable": bool(meta.get("immutable", CM_IMMUTABLE))}
    except Exception:
        return {"uid": CM_UID, "immutable": CM_IMMUTABLE}


def read_values() -> dict:
    if MODE == "dir":
        base = Path(MOUNT_DIR)
        return {p.name: p.read_text() for p in sorted(base.iterdir())
                if p.is_file() and not p.name.startswith(".") and p.name != "meta.json"}
    return {KEY: Path(MOUNT_FILE).read_text()}


@app.get("/healthz")
def healthz():
    # 就绪探针：READY_DELAY 秒之内不就绪（未就绪的新进程不接单）。
    if time.monotonic() - STARTED < READY_DELAY:
        return Response(content="not ready", status_code=503)
    return {"ok": True, "proc_id": PROC_ID}


@app.get("/serve")
def serve():
    meta = mount_meta()
    return {
        "proc_id": PROC_ID,
        "group": GROUP,
        "pid": os.getpid(),
        "mode": MODE,
        "cm_uid": meta["uid"],
        "cm_immutable": meta["immutable"],
        "values": read_values(),
    }


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")
