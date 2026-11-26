# 设备参数库：主库 + 查询副本（FastAPI + 双 SQLite）

标定员改完一批设备的偏移量后，复测端需要明确读到**某一次提交**。本服务提供：

- 多台设备的改动**一次提交**，返回一个单调递增的**提交号**；
- 主库与查询副本各用一个独立 SQLite 文件（WAL 模式）；
- 副本按**提交顺序回放每笔原始改动**，可限制每轮最多追几笔；
- 参数与回放进度**同一个事务**落库，崩溃不会出现「参数已改、进度没动」；
- **回放接续校验**：主库从旧备份恢复后可能用同一提交号记下另一笔标定，副本每轮
  回放前都核对两边截至副本进度的整段提交历史（以每笔的设备编号、参数名、数值为准的
  SHA-256 内容链），发现较早改动有出入就停住回放并保留副本参数与进度；
- 按设备编号批量查询，可带**最低提交号**与**最长等候时间**，返回参数、数据来源和同次读取所见的提交号；
- 一条 `docker compose up` 启动主库 + 副本两个容器。

## 回放接续校验（防备份恢复后的历史分叉）

主库从旧备份恢复后，提交号可能重新计数，同一个提交号对应的标定未必还是原来那笔。
副本**每轮**回放前都执行以下流程：

1. 副本带上自己的回放水位 `after` 请求主库 `/internal/replay-batch`；
2. 主库在**同一只读事务（同一读快照）**里返回三样东西：
   - `history_digest`：主库截至 `after` 的整段历史链摘要；
   - `latest_commit`：同一快照所见的主库最大提交号；
   - `commits`：同一快照里 `after` 之后待回放的批次（最多 `limit` 笔）；
3. 副本先比对链摘要，再决定是否回放：
   - **主库落后**（`latest_commit < after`）：主库还没追回到副本进度，本轮不回放，
     状态记为 `primary_behind`，等主库恢复后下轮自动续上；
   - **历史分叉**（两边同水位的链摘要不同）：即使最后一笔和当前参数都相同，只要
     较早的某笔改动有出入就会体现为摘要不同——立即停住回放，状态记为
     `history_diverged`，**副本的参数和进度原样保留**；
   - **核对失败**（主库不可达、应答缺字段等）：状态记为 `check_failed`，保留现场，
     下轮重试；
   - **核对通过**：状态恢复为 `ok`，自动回放同快照批次并继续追新。

链摘要为 `digest(seq) = SHA256(digest(seq-1) ‖ seq ‖ 规范化改动)`，规范化内容只含
设备编号、参数名、数值（params 按参数名排序的 JSON）。摘要按提交号 O(1) 存取：
正常轮询只传一个 64 字符摘要和增量批次，**不会从头扫描或重传已回放的整段日志**；
升级前的旧库在启动时做一次性回填，之后随提交增量维护。三种非通过状态在副本
`/progress` 的 `verification_status` 字段明确区分。

## 查询路由语义

对 `GET /devices/params?device_id=...&min_commit=N&max_wait_ms=T`：

1. 副本水位（已回放提交号）≥ `min_commit` → **直接读副本**，即使主库已有更新也不追新；
2. 副本没达到 → 轮询等待，最长等 `max_wait_ms` 毫秒；**等候期间主库写入和副本回放照常进行**；
3. 到时副本仍没达到 → 兜底查主库，主库达到则返回 `source=primary`；
4. 两边都没达到 → HTTP 200 + `ready=false`（未就绪），不返回半截数据。

每次读取在**一只读事务**里同时取水位和参数，因此 `snapshot_commit` 与返回参数是同一个一致快照。

## 目录结构

```
app/
  config.py            # 环境变量配置
  db.py                # SQLite 表结构、提交写入、链摘要、按序回放、同快照核对批次
  schemas.py           # Pydantic 模型
  client.py            # 副本 -> 主库 异步 HTTP 客户端（按事件循环持有连接）
  replay.py            # 回放线程：每轮链摘要核对 + 私有事件循环 + max_catchup 上限
  routers/primary.py   # 主库：写入 / 内部回放核对接口 / 兜底快照
  routers/replica.py   # 副本：等待 + 路由查询 + 核对状态观测
  main.py              # 应用工厂，按 APP_ROLE 装配
tests/                 # pytest 用例（进程内 ASGI 直连，无需起服务）
docker-compose.yml     # primary:8000 + replica:8001，各自独立卷
```

## docker compose 启动

```bash
docker compose up --build
# 主库   http://localhost:8000
# 副本   http://localhost:8001
```

关键环境变量（见 `docker-compose.yml`）：

| 变量 | 角色 | 说明 | 默认 |
| --- | --- | --- | --- |
| `APP_ROLE` | 两者 | `primary` / `replica` | `primary` |
| `DB_PATH` | 两者 | SQLite 文件路径 | `./data/primary.db` |
| `PRIMARY_URL` | 副本 | 主库地址 | `http://primary:8000` |
| `REPLICA_MAX_CATCHUP` | 副本 | **一轮最多回放几笔提交**，≤0 不限 | `5` |
| `REPLICA_POLL_INTERVAL` | 副本 | 轮询主库间隔秒数 | `0.2` |
| `REPLICA_LAG` | 副本 | 每轮回放后额外等待秒数，方便演示滞后 | `0` |

## API

### 主库

`POST /commits` — 多设备一起提交，返回提交号：

```bash
curl -X POST http://localhost:8000/commits \
  -H 'content-type: application/json' \
  -d '{"changes":[
    {"device_id":"DEV-1","params":{"offset":1.1}},
    {"device_id":"DEV-2","params":{"offset":2.2,"gain":1.0}}
  ]}'
# {"commit":1,"change_count":2}
```

同一提交内 `device_id` 不可重复、`params` 不可为空（422）。

### 副本查询

```bash
curl "http://localhost:8001/devices/params?device_id=DEV-1&device_id=DEV-2&min_commit=1&max_wait_ms=1000"
```

就绪响应：

```json
{
  "ready": true,
  "source": "replica",
  "snapshot_commit": 3,
  "min_commit": 1,
  "devices": {
    "DEV-1": {
      "device_id": "DEV-1",
      "params": {"offset": {"value": 1.2, "commit": 2}}
    }
  }
}
```

- `source`：`replica`（副本达到最低号，可能滞后于主库）/ `primary`（超时兜底）/
  `none`（两边都未达到）/ `unavailable`（兜底时主库不可达，HTTP 502）；
- `snapshot_commit`：同次读取所见的提交号（副本为回放水位，主库为最大提交号）；
- 每个参数带自己的 `commit`，即该参数最后一次被改动的提交号。

未就绪响应：

```json
{"ready":false,"source":"none","snapshot_commit":0,"min_commit":99,
 "devices":null,"reason":"primary_and_replica_both_below_min_commit"}
```

### 观测

- `GET /progress`：主库返回 `latest_commit`；副本额外返回 `replayed_commit`、`lag`
  以及回放接续核对结论：
  - `verification_status`：`ok`（核对通过并已续上）/ `history_diverged`（历史分叉，
    已停住回放）/ `primary_behind`（主库最大提交号落后于副本进度）/
    `check_failed`（主库不可达或应答异常）；
  - `verification_detail`：人类可读的原因说明；
  - `verification_at_seq`：记录该结论时的副本回放水位；
- `GET /health`：容器健康检查；
- 交互式文档：`/docs`（OpenAPI）。

## 数据模型

| 表 | 作用 |
| --- | --- |
| `commit_log(seq, created_at, change_cnt)` | 提交号主表，`seq` 即提交号 |
| `change_log(seq, seq_ord, device_id, params)` | 每笔**原始改动**（JSON 原样保存，保留提交内顺序） |
| `param_current(device_id, param_name, value, seq)` | 每设备每参数的当前值与最后改动提交 |
| `replay_progress(id=1, last_seq)` | 副本回放水位，与参数同事务更新 |
| `history_digest(seq, digest)` | 截至每个提交号的 SHA-256 历史链摘要（主/副本各一份，O(1) 核对） |
| `replay_verdict(id=1, status, at_seq, detail)` | 副本最近一次接续核对结论，持久化，重启后仍可见 |

回放只允许 `seq = last_seq + 1`，断序直接报错；重复拉取的提交幂等跳过。
每轮回放前先比对 `history_digest` 链摘要，核对不通过不写任何业务数据。

## 内部回放接口

`GET /internal/replay-batch?after=N&limit=M`（副本 → 主库）在**同一只读事务**里返回：

```json
{
  "after": 3,
  "latest_commit": 5,
  "history_digest": "9d643f0b…（64 位十六进制）",
  "commits": [ {"seq": 4, "created_at": "…", "changes": [ … ]} ]
}
```

核对依据（`history_digest`、`latest_commit`）与待回放批次（`commits`）取自同一读
快照，副本核对通过后直接回放本批次，无需第二次请求。

## 本地开发（无 Docker）

```bash
pip install -r requirements-dev.txt
pytest -q                      # 全量用例（含回放接续校验）
python scripts/demo.py         # 本机起两个 uvicorn 跑完整场景
```
