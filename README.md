# PFC 看门狗双优先级队列演练服务

机房调整交换机 PFC 看门狗前，用本服务在同一出口的**两条优先级队列**上做离散事件演练：
提交带时间戳的入队记录与 PFC 暂停记录，设定阻塞隔离阈值、恢复静默期和演练终点，
观察哪些包会丢、什么时刻隔离、静默多久后恢复。

服务提供两条通道：

- `POST /simulate`：一次性提交 JSON，整份算完再返回（原有接口，不变）。
- `GET /simulate/stream`：从只读挂载目录读取 NDJSON 归档，**边读边判边回传**，
  不用等整份日志读完才出结果（本次新增）。

## 一、模拟规则口径

所有时间字段均为非负数。`POST /simulate` 兼容原有的浮点/同单位数值输入；
流式接口 `GET /simulate/stream` 的归档与查询参数**一律使用整数毫秒**。

1. **同刻处理顺序**：同一时刻先按输入顺序应用全部入队/暂停记录更新队列与暂停状态，
   再统一判定隔离或恢复，最后才处置报文。归档里同一时刻的入队行与暂停行可以任意交错，
   但语义始终是**先列入队、再列暂停**。
2. **暂停覆盖**：新暂停记录覆盖该队列的剩余暂停时长（`pause_until = time + duration`）；
   `duration = 0` 立即解除暂停。
3. **隔离条件**：队列有包待发、且连续受暂停限制累计满 `threshold` 才隔离。
   - 连续计时从「暂停中且积压非空」开始；暂停解除或积压清空即清零；
   - 暂停自然到期时刻恰好等于阈值时刻时，按**先解停**处理（不隔离），积压立即发出。
4. **隔离处置**：隔离时刻丢弃全部积压（原因 `isolation_backlog`）；隔离期间到达的新包
   一律丢弃（原因 `isolated`）；另一级队列不受影响，照常转发。
5. **静默与恢复**：隔离时刻开始计静默（`silence_until = 隔离时刻 + silence`）；
   隔离期间每收到一条**正时长**暂停，静默重新起算；`duration=0` 只解停、不重算静默。
   暂停已结束**且**静默期满，队列才恢复。
6. **同刻撞车细则**（均遵循「先输入、后判定、再处置」）：
   - 恢复时刻与新包同刻：该包按隔离期间到达丢弃，随后队列恢复；
   - 解停（自然到期或 `duration=0`）与阈值同刻：解停优先，不隔离。
7. **终点处理**：处理到 `end` 当刻（含该刻的输入与判定）。终点仍被暂停的报文逐包以
   `pending` 记录回传。
8. **长间隔不扫描**：纯事件驱动。每个队列的内部事件只有三个候选时刻——
   暂停到期、达到隔离阈值（`streak_start + threshold`）、静默期满；
   主循环每次直接跳到下一个输入时刻或下一个内部事件时刻，时间跨度再大也不逐毫秒推进。

## 二、流式 NDJSON 回放：`GET /simulate/stream`

### 查询参数

| 参数 | 类型 | 约束 | 含义 |
| --- | --- | --- | --- |
| `filename` | string | 归档目录下的**裸文件名** | 要回放的 `.ndjson` 文件 |
| `threshold` | int 毫秒 | `> 0` | 阻塞隔离阈值 |
| `silence` | int 毫秒 | `>= 0` | 恢复静默期 |
| `end` | int 毫秒 | `> 0` | 演练终点 |

`filename` 不含路径分隔符；服务会 `resolve()` 后校验仍在归档目录内，拒绝 `../` 与
目录外符号链接（400）；文件不存在返回 404；参数类型/范围不合法返回 422。

### 归档行格式（每行一个 JSON 对象）

```json
{"type":"enqueue","id":"p0","queue":0,"time":0}
{"type":"pause","queue":0,"time":0,"duration":12}
```

- 入队：`type`、`id`（非空字符串，全局唯一）、`queue`（0/1）、`time`。
- 暂停：`type`、`queue`（0/1）、`time`、`duration`（`0` 表示解除）。
- 所有时间与 `duration` 必须是**非负整数**（`true/false`、浮点、字符串都算坏行）。
- 日志必须按 `time` 非递减排列；同一时刻的记录可以任意交错。

### 响应：`application/x-ndjson`，一行一条事件

| `type` | 字段 | 含义 |
| --- | --- | --- |
| `sent` | `queue,packet_id,time` | 报文在该刻发出 |
| `dropped` | `queue,packet_id,time,reason` | 丢弃；`isolation_backlog` 或 `isolated` |
| `isolated` | `queue,time` | 队列在该刻进入隔离 |
| `recovered` | `queue,time` | 队列在该刻恢复转发 |
| `pending` | `queue,packet_id,time` | 终点当刻仍待发的报文，逐包一条 |
| `done` | `end,lines,counts` | 整份日志读完并处理到终点后发出 |
| `error` | `line,message,lines_read` | 遇到坏行，给出**行号**后结束 |

判定一条回传一条，HTTP 200 先返回，事件随后逐行写出；`done`/`error` 一定是最后一行。

### 流式与内存边界

- **同刻整组确认**：同一时刻的记录先攒成一组，只有读到**更晚时刻的有效行**或 EOF 才判定。
  因此不会在“同刻暂停行还没读到”时提前把包发出去。
- **坏行收尾**：坏行会使尚未确认的同刻组整体作废（不使用不完整的同刻输入），随后输出
  `error` 并停止，绝不输出 `done`。已确认的较早时刻事件已经回传，不受影响。
- **固定上限**（`app/replay.py` 顶部常量，均按**条数**计）：

  | 常量 | 值 | 作用 |
  | --- | --- | --- |
  | `MAX_LINE_BYTES` | 64 KiB | 单行字节上限，超长按坏行处理 |
  | `MAX_INPUT_GROUP` | 10 000 | 同刻暂存输入上限 |
  | `MAX_PENDING_PER_QUEUE` | 10 000 | 每个队列待发积压上限 |

  内存中的输入组与待发积压都不会随日志变长而无限增长；超限各自以带行号的 `error` 结束。
- **待回传结果不落列表**：路由逐条 `yield` 单行 NDJSON，内存中驻留的结果只有当前这一条；
  客户端慢时生成器停在 `yield`，由 ASGI 服务器施加背压，不会在应用侧堆积。
- **报文 id 唯一由归档保证**：服务不建全局 id 集合，内存不随日志长度增长。
- **不阻塞其它请求**：Starlette 把同步生成器放进线程池逐条驱动，慢客户端只会让它停在
  `yield` 处，不占事件循环。

## 三、目录结构

```
app/
  models.py    # Pydantic v2 请求/响应模型与语义校验
  engine.py    # 批量离散事件演练引擎（无框架依赖，可单测）
  replay.py    # 流式 NDJSON 增量引擎（有界缓冲、同刻整组、坏行收尾）
  main.py      # FastAPI 路由（/simulate、/simulate/stream、/health、/docs）
tests/         # 引擎 13 项 + API 4 项 + 流式 26 项
examples/
  sample_request.json          # POST /simulate 示例
  sample_archive.ndjson        # 流式样例（正常）
  same_moment_backlog.ndjson   # 流式样例（同刻积压 + 隔离后恢复）
  broken_archive.ndjson        # 流式样例（第 5 行坏行）
Dockerfile
docker-compose.yml
requirements.txt
```

## 四、启动方式

### Docker Compose（题目要求）

`docker-compose.yml` 把 `./examples` 以**只读**方式挂载到容器内 `/data`，
并设置 `PFC_ARCHIVE_DIR=/data`：

```bash
docker compose up --build
curl -N 'http://localhost:8000/simulate/stream?filename=sample_archive.ndjson&threshold=10&silence=5&end=100'
```

### 本地直接运行（本沙箱无 Docker 守护进程时采用）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
PFC_ARCHIVE_DIR=./examples uvicorn app.main:app --host 0.0.0.0 --port 8000

# 批量接口：
curl -X POST http://localhost:8000/simulate \
  -H 'Content-Type: application/json' --data @examples/sample_request.json

# 流式接口（-N 关闭 curl 缓冲，逐行观察）：
curl -N 'http://localhost:8000/simulate/stream?filename=sample_archive.ndjson&threshold=10&silence=5&end=100'
```

## 五、请求与响应（`POST /simulate`）

请求字段：`threshold`（>0）、`silence`（≥0）、`end`（>0）、`packets[]`、`pauses[]`。
报文对象：`id`（全局唯一）、`queue`（0/1）、`enqueue_time`；
暂停对象：`queue`、`time`、`duration`（0 表示解除）。

响应按队列给出：

- `sent`：发出的包及发出时刻；
- `dropped`：丢弃的包、时刻与原因（`isolation_backlog` / `isolated`）；
- `pending`：终点当刻仍待发的包 id（入队顺序）；
- `isolation_times` / `recovery_times`：隔离与恢复时刻；
- 顶层另汇总 `isolations`、`recoveries` 事件流与 `summary` 计数。

## 六、自测记录（实测）

环境：Python 3.11.2，FastAPI 0.165.0，uvicorn 0.55.0，pydantic 2.14.4，pytest 9.2.0。

```
$ python -m pytest tests/ -q
43 passed in 1.2s
```

流式引擎与批量引擎的一致性用 500 组随机日志做过差分对拍（相同的 threshold/silence/end
与随机入队/暂停，经 `curl` 相同口径比较 `sent`/`dropped`/`pending`/`isolated`/`recovered`）：
**0 处不一致**。单测里 `test_streaming_matches_batch_engine_on_sample` 固化了同一份样例的比对。

流式专项（`tests/test_stream.py`）覆盖：逐条回传、同刻整组未读齐不判定、同刻先入队后暂停、
终点待发逐包回传、坏行带行号收尾且不输出 `done`、坏行前已确认事件保留、10 种坏行变体、
时间回退、晚于终点、同刻输入超限、待发积压超限、`/simulate/stream` 的 NDJSON 响应、
400/404/422。

### 实测：同刻积压

`examples/same_moment_backlog.ndjson`（t=50 四条入队与一条暂停同刻，阈值 10、静默 5）：

```
$ curl -sN '.../simulate/stream?filename=same_moment_backlog.ndjson&threshold=10&silence=5&end=1000'
{"type":"isolated","queue":0,"time":60}
{"type":"dropped","queue":0,"packet_id":"a","time":60,"reason":"isolation_backlog"}
{"type":"dropped","queue":0,"packet_id":"b","time":60,"reason":"isolation_backlog"}
{"type":"dropped","queue":0,"packet_id":"c","time":60,"reason":"isolation_backlog"}
{"type":"dropped","queue":0,"packet_id":"d","time":60,"reason":"isolation_backlog"}
{"type":"recovered","queue":0,"time":350}
{"type":"sent","queue":0,"packet_id":"e","time":400}
{"type":"done","end":1000,"lines":6,"counts":{"sent":1,"dropped":4,"pending":0,"isolated":1,"recovered":1}}
```

四条同刻入队读齐后才判定，t=60 满阈值隔离并逐包丢弃积压；t=350 静默期满恢复。

### 实测：坏行收尾

```
$ curl -sN '.../simulate/stream?filename=broken_archive.ndjson&threshold=10&silence=5&end=100'
{"type":"sent","queue":1,"packet_id":"q0","time":2}
{"type":"error","line":5,"message":"JSON 解析失败：Expecting property name enclosed in double quotes（行内第 29 列）","lines_read":5}
```

第 4 行及之前（t≤4）的事件已回传；坏行报行号后结束，无 `done`。

### 实测：不是等整份读完才回传

用一份“前段（t≤99）事件密集、尾部只有一条 `time=10^8` 记录”的临时日志实测：
`curl -N` 的首行 `isolated`（t=10）在约 23 ms 内返回，此时服务端尚未处理到尾部记录，
说明回传与读取并行、不是整份读完才出结果。
另用 5 万行（约 3 MB）临时日志压测：`time_starttransfer` 约 23 ms，
全程回传 42 858 行事件约 1.6 s（逐行读取；`done` 行含真实行数）。

### 反向代理注意

`StreamingResponse` 已带 `X-Accel-Buffering: no` 与 `Cache-Control: no-cache`；
若前面还有 nginx，需自行关闭 `proxy_buffering`。uvicorn 直连（或 Compose 默认）无需额外设置。

## 七、余项与限制

- **本沙箱没有 Docker 守护进程**：`docker-compose.yml` 与 `Dockerfile` 已按
  `python:3.11-slim` 编写并挂载 `./examples:/data:ro`，但**未能在本机构建/启动容器**。
  已用本地 uvicorn + `PFC_ARCHIVE_DIR=./examples` 实测等价链路（挂载目录 → 流式接口 →
  `curl -N`），健康检查与 400/404/422 均按预期。
- **报文 id 唯一性未在流式路径校验**：题目要求归档保证唯一；逐条建全局集合会让内存随
  日志长度增长，与固定上限要求冲突，故不校验。若需要，可增加有界近似校验。
- **坏行之前的同刻组会整体作废**：如果坏行恰好跟在同刻记录之后，该同刻组已读入但未确认，
  按“不使用不完整同刻输入”的口径丢弃。更早时刻已确认的事件不受影响。
- **文件名仅支持裸文件名**：不支持子目录或通配符；需要多文件请挂载多个或改名。
- 模型固定为同一出口两条队列（`queue` 仅接受 0/1）；未做报文长度/带宽建模，
  同刻可按 FIFO 批量发出。
