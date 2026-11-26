# 联考阅卷跨点调卷服务

两个可独立重启的 FastAPI 阅卷点。每个服务使用自己的 SQLite 文件，两点之间通过 HTTP 交接答卷。调卷以“单号”为幂等键，保证回执丢失、进程重启后接收点不重复入账，原点也不会重新开放已转走的答卷。

## 1. 启动

```bash
docker compose up --build -d
docker compose ps
```

- 阅卷点 A（默认发起调卷到 B）：<http://localhost:8000/docs>
- 阅卷点 B（接收点，也可反向调 A）：<http://localhost:8001/docs>

停止/重启：

```bash
docker compose restart grading-a
docker compose restart grading-b
docker compose logs -f grading-a grading-b
docker compose down        # 保留命名卷中的 SQLite
docker compose down -v     # 同时删除演示数据
```

容器内数据库分别是：

- A：`/data/grading-a.db`，命名卷 `grading-a-data`
- B：`/data/grading-b.db`，命名卷 `grading-b-data`

Compose 已配置：

- A 内置 `A-001` … `A-008`；
- B 内置 `B-001`、`B-002`；
- B 的未交分卷限额 `MAX_UNSCORED=5`，即初始只剩 3 个接收名额；
- A 的默认接收地址是容器网络内的 `http://grading-b:8000`。

## 2. 在 `/docs` 中的操作顺序

### 2.1 开卷并读取匿名正文

在 A 的 `/docs` 中调用：

```http
POST /papers/A-001/open
```

响应的 `body` 是内置匿名答卷正文；重复调用会返回同一正文，并给出 `already_open: true`。

也可以用请求体：

```http
POST /open
Content-Type: application/json

{"paper_no": "A-001"}
```

### 2.2 交分

```http
POST /papers/A-001/score
Content-Type: application/json

{"score": 88, "comment": "要点完整", "grader": "teacher-1"}
```

也支持：

```http
POST /score
{"paper_no": "A-001", "score": 88}
```

默认分数范围是 `0`–`100`，可用环境变量 `SCORE_MIN`、`SCORE_MAX` 调整。

### 2.3 填单号和一批卷号调卷

在 A 的 `/docs` 调用 `POST /transfers`。因为 Compose 已设置默认 B 地址，请求体可以省略 `target_base_url`：

```json
{
  "order_no": "TR-DEMO-001",
  "paper_nos": ["A-001", "A-002", "A-003"]
}
```

如需显式指定，在宿主机浏览器/Swagger 中也应填写容器网络地址：

```json
{
  "order_no": "TR-DEMO-001",
  "paper_nos": ["A-001", "A-002", "A-003"],
  "target_base_url": "http://grading-b:8000",
  "target_site": "point-b"
}
```

主要响应字段：

```json
{
  "order_no": "TR-DEMO-001",
  "status": "accepted",
  "decision": "accepted",
  "transferred_paper_nos": ["A-002", "A-003"],
  "kept_at_origin_paper_nos": ["A-001"],
  "transferred": ["A-002", "A-003"],
  "kept_at_origin": ["A-001"]
}
```

`transferred` / `kept_at_origin` 是短别名，方便脚本断言。

### 2.4 查看单据

```http
GET /transfers/TR-DEMO-001
POST /transfers/TR-DEMO-001/retry
GET /transfers?status=pending_receiver
POST /transfers/recover-pending
```

接收点可按原单号查回首次决定：

```http
GET  http://localhost:8001/internal/transfers/TR-DEMO-001
POST http://localhost:8001/internal/transfers
```

## 3. 业务状态和一致性设计

### 原点状态

每卷状态为：

- `unopened`：可开卷；
- `open`：已开卷、尚未交分；
- `scored`：已交分；
- `transfer_pending`：已被调卷单选中，接收结果未最终确认，原点禁止开卷/交分；
- `transferred_out`：接收点已确认接收，原点永久禁止再开。

受理调卷的同一个 SQLite `BEGIN IMMEDIATE` 事务中完成：

1. 检查单号是否已经存在；
2. 读取并锁定所选卷；
3. `open` / `scored` 卷列入 `kept_at_origin`，不动其状态，仍可在原点交分；
4. `unopened` 卷改为 `transfer_pending`；
5. 写入 `transfer_orders` 和 `transfer_items`。

因此开卷和调卷并发时只有两种一致结果：

- 开卷事务先提交：调卷单看到已开卷，该卷留在原点；
- 调卷事务先提交：开卷请求看到 `transfer_pending`，返回 `409 paper_transfer_paused`。

### 接收点限额和整批入账

接收点在一个 `BEGIN IMMEDIATE` 事务中：

1. 以 `order_no` 查 `inbound_orders`；若已存在，直接返回首次保存的接收/拒收结果，并标记 `idempotent_replay: true`；
2. 统计 `status NOT IN ('scored','transferred_out')` 的未交分卷数；
3. 若 `当前未交分数 + 本批卷数 > MAX_UNSCORED`，写入 `decision='rejected'` 和 `reason='quota_exceeded'`，不插入任何答卷；
4. 否则在同一事务中写入接收单、明细和全部答卷，新卷状态为 `unopened`，立即可开卷。

如果接收点明确拒收，原点收到 `decision='rejected'` 后把本单候选卷从 `transfer_pending` 恢复为 `unopened`，清空当前调卷单关联；之后可以正常开卷。同一单号永远查回首次拒收结果，即使之后空额出现也不会改变。要在空额出现后重转，应使用新单号。

### 回执丢失、重启和幂等

关键顺序是“原点先持久化暂停状态，再发 HTTP”：

1. 原点提交 `transfer_pending` 和 `pending_receiver` 单据；
2. 调用接收点；
3. 接收点把“单号决定 + 整批答卷”原子提交到自己的 SQLite；
4. 若响应在网络中丢失、原点在第 3 步后重启，原点单据仍是 `pending_receiver`，相关卷仍禁止开卷；
5. 原点重启后的后台对账线程，或人工调用 `POST /transfers/{order_no}/retry`，用同一单号再次请求接收点；
6. 接收点按单号返回原结果，不重复插入；
7. 原点据此把候选卷改为 `transferred_out`，或在拒收时恢复为 `unopened`。

### 并发重试与旧请求超时

同一个单号可能被多个请求同时处理：后台对账、组长显式重试、以及最初仍在等回执的请求。规则如下：

- **原点已有结果时**：较旧的请求在等待回执时发生超时等传输失败，会先按单号重新读取单据；若重试或后台对账已经确认了接收点决定，就按该已提交结果正常答复（响应带 `recovered_by_concurrent_request: true`），**不会**把本次传输错误写进单据。
- **原点仍未确认时**：仍返回 `transfer_receipt_uncertain`（503），单据保留 `last_error`，待转卷继续 `transfer_pending` 暂停开卷，等待重试。
- 传输错误的记录使用带 `status = 'pending_receiver'` 条件的 UPDATE，因此已最终确认的单据不会被迟到的错误覆盖。
- 若两个请求都拿到接收点回执，先完成 `finalize` 的一次生效；后到者读到终态后直接返回该终态，不重复改写卷状态或覆盖首次决定。

### 查单/列单的单次快照

`GET /transfers/{order_no}` 与 `GET /transfers` 先开启一个 SQLite 读事务，再依次读取单据行和明细行。因此同一响应中的 `status`、卷号清单和逐卷 `disposition` 一定来自**同一次已提交的读取快照**，不会出现“单据仍 `pending_receiver`、明细却已 `transferred`”的组合。写入路径在提交前也用同一事务快照构造响应。

SQLite 使用 `synchronous=FULL`、WAL 和 `busy_timeout`。每个服务只连接自己的 `DATABASE_PATH`，可单独 `docker compose restart`。

## 4. 主要 HTTP 接口

| 用途 | 方法和路径 |
| --- | --- |
| 健康检查/限额 | `GET /health`, `GET /capacity` |
| 列卷/查卷 | `GET /papers`, `GET /papers/{paper_no}` |
| 开卷取正文 | `POST /papers/{paper_no}/open`, `POST /open` |
| 交分 | `POST /papers/{paper_no}/score`, `POST /score` |
| 发起/重试调卷 | `POST /transfers`, `POST /transfer` |
| 查询调卷单 | `GET /transfers/{order_no}` |
| 显式重试 | `POST /transfers/{order_no}/retry` |
| 批量恢复未知单 | `POST /transfers/recover-pending` |
| 接收点交接 | `POST /internal/transfers` |
| 接收点按单号查询 | `GET /internal/transfers/{order_no}` |

常见别名字段也可识别，例如 `order_id/orderNo/单号`、`paper_ids/paperNumbers/卷号`、`score/points/分数`。

## 5. 已做的实测

本沙箱没有 `docker` / `dockerd` 可执行文件，因此未能在这里实际执行 `docker compose up`；已用两个真实 uvicorn 进程、两个独立 SQLite 文件和一个“吞掉首次回执”的故障代理完成等价 HTTP/重启实测。

安装普通运行依赖后可复跑：

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt

python scripts/live_smoke.py
python scripts/concurrency_check.py
python scripts/consistency_check.py
```

本次交付前实际运行结果：

```text
[1/3] 开卷/调卷交错与拒收实测通过：
  ✓ 开卷 A-001 并取得正文
  ✓ 调卷时 A-001 已开卷留下，A-002/A-003 转走
  ✓ 已开卷留下的 A-001 在原点交分
  ✓ 原点不能再开已转走的 A-002
  ✓ 接收点开 A-002 取到交接正文并交分
  ✓ 两点其他卷仍可照常开卷、交分
  ✓ 超限额批次被明确拒收，结果列为留在原点
  ✓ 拒收后 A-005 恢复原点开卷资格
  ✓ 原单号重试查回首次拒收，不因后来有空额而改变
  ✓ 新单号在空额出现后可正常整批接收，已开卷 A-005 留下
  ✓ 接收点独立重启后，SQLite 中的拒收结果仍可查回

[2/3] 丢回执 + 原点重启恢复实测通过：
  ✓ 首次交接回执被故障代理吞掉，原点返回“结果未知”
  ✓ 回执丢失后待转卷在原点持续暂停开卷
  ✓ 核对接收点：回执虽丢失，接收决定和两卷已原子入账
  ✓ 原点重启后后台凭原单号自动对账，查回接收点原接收结果
  ✓ 再次用原单号显式重试，原点返回同一最终结果
  ✓ 接收点按单号幂等，重复请求未重复入账
  ✓ 恢复完成后原点不会再开已转走的卷
  ✓ 接收点重启后仍只有两卷，接收记录持久化

[3/3] 重试先确认、旧请求后超时实测通过：
  ✓ 旧请求等待期间，其他卷照常开卷、交分
  ✓ 旧请求仍等回执时，同一单号重试先确认了接收点决定
  ✓ 确认后旧请求才超时，仍按已记录决定正常答复
  ✓ 超时未在单据上留下错误，状态仍为 accepted
  ✓ 原点不会再开已转走的卷，接收记录仅一份

LIVE_SMOKE_OK
RACE_OK: 13 opened-and-kept, 11 transferred; no inconsistent outcome
SNAPSHOT_OK: 1428 order reads during concurrent transfers, all status/item snapshots consistent

临时 SQLite 目录: /tmp/grading-consistency-...
  ✓ 查单跨提交读取：状态与逐卷去向来自同一次提交
  ✓ 列单跨提交读取：单据状态与明细一致
  ✓ 重试先确认、旧请求后超时：按已记录决定答复，单据无 last_error
  ✓ 原点仍未确认：回执未知，待转卷继续暂停开卷
CONSISTENCY_OK
```

并发检查让 24 卷分别同时发起“开卷”和“调卷”。每次运行中“先开卷并留下”和“先调卷并转走”的数量会随调度变化（例如曾测得 11/13、13/11），但结果全部满足：开卷先成功则调卷单保留该卷；调卷先成功则开卷返回 409、接收点恰有一份卷，没有重复或状态不一致。`SNAPSHOT_OK` 是在并发调卷期间反复查询/列单，逐条断言状态、卷号清单和逐卷去向互相吻合。

`consistency_check.py` 用确定性插入点复现“查单读到一半时另一请求提交了最终结果”，并分别验证单查与列单都返回同一提交状态；同时用本地假接收点验证“重试先确认、旧请求后超时”和“原点仍未确认则继续暂停”两条路径。对修复前的代码，该脚本会在第一条断言处失败。

另外已验证：

- `docker-compose.yml` 可被 YAML 解析，包含两个服务和两个独立命名卷；
- 运行依赖可安装到全新目标目录，FastAPI 应用可导入；
- `python -m compileall app` 通过。

## 6. 未完成项与限制

1. **本环境无 Docker 命令/守护进程**，所以没有实际构建镜像或执行 `docker compose up`；Compose 文件和 Dockerfile 是按标准 `python:3.12-slim` + uvicorn 方式编写的，首次在有 Docker 的环境中应再跑一次 `docker compose up --build`。
2. 未实现阅卷员身份认证/领取锁；需求只要求匿名答卷、开卷取正文和交分，因此当前把“开卷”建模为状态转换，不区分具体阅卷员。
3. 分数当前允许对同一卷更新（响应中用 `previously_scored` 提示）；如果考试规则要求“一次交分不可改”，可再加约束或复核接口。
4. 后台对账默认每 3 秒扫描一次 `pending_receiver`；也可随时调用 retry/recover 接口立即对账。
5. 传输超时后“原点是否已有结果”只看本服务的 SQLite。若接收点已入账、但原点既未收到回执也尚未被重试/对账确认，仍按需求返回“回执未知”并暂停开卷；确认依赖随后一次同单号重试，而不是在本请求里反查接收点。
6. 查单/列单的“同一次提交快照”由 SQLite 读事务保证（单进程内、WAL 模式）。若将来把 SQLite 换成多主/异步副本，需要在新存储上显式提供等价的读快照语义。
