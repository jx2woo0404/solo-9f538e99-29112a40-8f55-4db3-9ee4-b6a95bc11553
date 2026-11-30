# ConfigMap 发版演练（不可变对象 / 同名替换 / 目录挂载 vs subPath）

用 FastAPI 在本地模拟 Kubernetes ConfigMap 的**不可变对象**与两种挂载方式，
用**真实 HTTP 样例进程**（非 mock）演示：不可变后普通发版被拒绝、值班员按
当前 UID 同名替换、替换不触发滚动、目录组补位进程挂当前对象而旧进程仍读原对象。

## 语义映射

| K8s 行为 | 本地模拟 |
| --- | --- |
| ConfigMap 对象（UID + immutable + data） | `DATA_DIR/configmap.json`，原子写入（临时文件 + fsync + rename），重启可恢复 |
| ConfigMap 写到数据卷 | `DATA_DIR/objects/<uid>/<key>` 每对象一个目录，每键一个文件；旧对象目录保留 |
| `immutable: true` 拒绝普通更新 | `POST /configmap/publish` 返回 409，当前对象不动 |
| 同名删除重建（新 UID） | `POST /configmap/replace`：校验 `current_uid` → 写新对象（新 UID，默认仍不可变）→ 归档旧对象 |
| 目录挂载：进程读的是启动时挂的那个对象目录 | `dir-main` 组进程每次请求实时读自己的对象目录，**不因发版/替换重建** |
| 替换后补位 Pod 挂当前对象 | 目录组停掉一台后，补位进程指向新 UID 的目录；老进程继续读旧目录 |
| subPath：绑定挂载不随更新 | 每个 subPath 进程在启动时把键正文复制成私有快照（含对象元数据） |
| subPath 只在所挂文件正文变更时重建 | 变更时才滚动换版（`/configmap/publish` 用可变对象时） |
| Pod 重建 | 杀掉旧样例进程、起新样例进程（新 PID、新快照） |
| 就绪探针 / 未就绪不接单 | 样例进程 `/healthz`，控制器只把请求路由给 ready 进程 |
| maxSurge=1（全场） | 存活进程数（含等待就绪的候选）≤ 总期望副本 + 1 |
| 候选启动失败 | 注入 `FAIL_START`，进程非零退出；旧进程继续服务，名额释放后可重试 |

## 预置拓扑

| 组 | 挂载方式 | 所挂键 | 副本 |
| --- | --- | --- | --- |
| `dir-main` | 目录挂载 | 整个对象目录 | 2（`DIR_REPLICAS` 可调；预置两台方便停一台补位） |
| `sub-single` | subPath | `greeting.txt` | 1 |
| `sub-pair` | subPath | `features.txt` | 2 |

## 运行

本地（Python 3.11+）：

```bash
pip install -r requirements.txt
DATA_DIR=./data uvicorn app.controller:app --port 8000
```

Docker Compose（样例进程由控制器在容器内以子进程拉起，无需 docker-in-docker）：

```bash
docker compose up --build
```

打开 http://127.0.0.1:8000/docs 即可在 Swagger UI 里完成下面全部步骤。

## 演示步骤（也可直接跑脚本）

```bash
python scripts/demo_immutable.py --base http://127.0.0.1:8000
# 重启控制器后核对持久化：
python scripts/demo_immutable.py --base http://127.0.0.1:8000 --restart-check
```

1. `POST /configmap/immutable {"immutable": true}`：把当前对象设为不可变（只能 false→true）。
2. `POST /configmap/publish`：被拒绝（409），`GET /configmap` 的 UID/正文不变。
3. `POST /configmap/replace` 带错误 `current_uid`：409，当前对象不变。
4. 带当前 UID + `greeting.txt`/`features.txt` 完整正文：成功，**新 UID、仍不可变、不触发滚动**；
   `GET /groups` 可见各组 PID 未变，`POST /groups/{name}/call` 的 `served_by.mounted_uid` 仍是旧 UID。
5. `POST /groups/dir-main/members/{id}/kill` 停一台：目录组补位进程的 `mounted_uid` 为新 UID；
   旧进程 `mounted_uid` 仍为旧 UID、读到旧正文；试发请求同时返回实际挂载 UID 和读到的正文。
6. 用旧 UID 再替换：409，当前对象不变。
7. 重启控制器（`docker compose restart`）：`GET /configmap` 仍能查到当前 UID、正文与 `immutable=true`；
   重启后重新拉起的进程全部挂当前对象。

> 注：不可变后 `scripts/demo_interleaved.py`（普通发版场景）会被拒绝；
> 它只适用于初始仍可变的 `DATA_DIR`，用于验证滚动调度上限等旧场景。

## API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /configmap` | 当前对象 UID、`immutable`、generation、所有键正文 |
| `POST /configmap/immutable` | 把当前对象设为不可变（不可回退） |
| `GET /configmap/metrics` | 不可变状态与普通发版预期状态码 |
| `POST /configmap/publish` | 普通发版；不可变时 409。可带 `delay_ready_seconds`、`fail_start`、`group_options` |
| `POST /configmap/replace` | 同名替换：`current_uid` + 两个键完整正文（新对象保持不可变）；UID 不符 409、写入失败 500，均保留当前对象 |
| `GET /configmap/objects` / `GET /configmap/objects/{uid}` | 按 UID 查对象正文（含被替换下来的旧对象） |
| `GET /configmap/history` | 被同名替换下来的历史对象归档 |
| `GET /groups` | 各组运行/就绪数、**每个成员实际挂载的 UID/immutable**、全场名额（`extra ≤ 1`） |
| `POST /groups/{name}/call?member=<id>` | 向组内就绪进程（可指定成员）发请求，返回实际接单进程、**实际挂载 UID** 和读到的正文 |
| `POST /groups/{name}/members/{member_id}/kill` | 人工停掉一台副本，触发补位（挂当前对象） |
| `POST /groups/{name}/retry` | 候选失败释放名额后立即重试（另有 6s 自动重试） |
| `GET /rollouts` | 各组换版状态；**所有副本实读值符合新版才报完成** |
| `GET /events` | 调度事件流水 |

## 换版调度规则（`app/controller.py` 引擎）

1. 每组始终 ≥1 个就绪进程：就绪数 ≥2 的组**先杀一个旧进程再开候选**（不占全场名额）；
   单副本组只能占用全场唯一的 +1 名额起候选，名额被占时 `waiting_slot`。
2. 候选未就绪不进路由；候选就绪后若超出期望副本，退役旧进程。
3. 候选启动失败：进程退出被收割、名额立即释放，旧进程继续服务，
   6s 后自动重试或手动 `POST /groups/{name}/retry`（fail 注入为一次性，重试即正常）。
4. 完成判定：组内无候选、无旧版进程，且**逐个调用 `/serve` 核对实读值**全部等于新版正文。
5. 普通发版（可变对象）按正文差异触发 subPath 换版；**同名替换不触发任何滚动**，
   只有后续补位进程挂当前对象。替换后的对象目录保留，旧进程一直能读原正文。
6. 同一数据卷只允许一个控制器（`DATA_DIR/controller.lock` 独占锁）。

## 已验证 / 待补

已验证（本机 Python 3.11 + 临时依赖目录，脚本断言全部通过）：
- 不可变设置、普通发版 409、错误 UID 409、写入失败（目录只读）500 且当前对象不变；
- 同名替换得到新 UID、不触发滚动（各组 PID 不变、原副本仍挂旧 UID）、旧对象归档可查；
- 目录组停一台 → 补位挂当前 UID，旧进程读旧正文/新进程读新正文，新旧挂载并存；
- 旧 UID 重试 409、当前对象不变；重启后 UID/正文/immutable 均保持；
- 旧脚本 `demo_interleaved.py` 在可变对象上三场景仍通过；`/docs` 200；compose.yaml 可解析。

待补 / 已知限制：
- **本环境无 docker/podman，`Dockerfile`/`compose.yaml` 未实际构建运行**；
  按 `docker compose up --build` 首跑时请复核镜像内子进程拉起与端口段。
- 控制器重启会清理残留样例进程并全部重新拉起（挂当前对象），不保留重启前的进程状态。
- 同名替换的归档追加写不是事务：极端断电下可能归档多条，但当前对象指针切换是原子的。
- 多进程同时宕机等极端调度情形未做精细处理；无认证/TLS，仅限本地演练。
