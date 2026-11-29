# PFC 看门狗双优先级队列演练服务

机房调整交换机 PFC 看门狗前，用本服务在同一出口的**两条优先级队列**上做离散事件演练：
提交带时间戳的入队记录与 PFC 暂停记录，设定阻塞隔离阈值、恢复静默期和演练终点，
观察哪些包会丢、什么时刻隔离、静默多久后恢复。

## 一、模拟规则口径

所有时间字段同单位（毫秒、微秒均可，按数值比较），均为非负数。

1. **同刻处理顺序**：同一时刻先按输入顺序应用全部入队/暂停记录更新队列与暂停状态，
   再统一判定隔离或恢复，最后才处置报文。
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
7. **终点处理**：处理到 `end` 当刻（含该刻的输入与判定）；晚于 `end` 的输入返回 422。
   终点仍被暂停的报文保留在 `pending` 中。
8. **长间隔不扫描**：纯事件驱动。每个队列的内部事件只有三个候选时刻——
   暂停到期、达到隔离阈值（`streak_start + threshold`）、静默期满；
   主循环每次直接跳到下一个输入时刻或下一个内部事件时刻，时间跨度再大也不逐毫秒推进
   （`tests/test_engine.py::test_long_interval_uses_event_jumps_not_millisecond_scan`
   用终点 `10^9`、稀疏事件验证）。

## 二、目录结构

```
app/
  models.py    # Pydantic v2 请求/响应模型与语义校验
  engine.py    # 离散事件演练引擎（无框架依赖，可单测）
  main.py      # FastAPI 路由（/simulate、/health、/docs）
tests/         # 引擎 13 项 + API 4 项自测
examples/sample_request.json
Dockerfile
docker-compose.yml
requirements.txt
```

## 三、启动方式

### Docker Compose（题目要求）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/docs ，在 POST /simulate 上 Try it out
```

### 本地直接运行（本沙箱无 Docker 守护进程时采用）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
# 试跑：
curl -X POST http://localhost:8000/simulate \
  -H 'Content-Type: application/json' \
  --data @examples/sample_request.json
```

## 四、请求与响应

请求字段：`threshold`（>0）、`silence`（≥0）、`end`（>0）、`packets[]`、`pauses[]`。
报文对象：`id`（全局唯一）、`queue`（0/1）、`enqueue_time`；
暂停对象：`queue`、`time`、`duration`（0 表示解除）。

响应按队列给出：

- `sent`：发出的包及发出时刻；
- `dropped`：丢弃的包、时刻与原因（`isolation_backlog` / `isolated`）；
- `pending`：终点当刻仍待发的包 id（入队顺序）；
- `isolation_times` / `recovery_times`：隔离与恢复时刻；
- 顶层另汇总 `isolations`、`recoveries` 事件流与 `summary` 计数。

## 五、自测记录（实测）

环境：Python 3.11.2，FastAPI 0.165.0，uvicorn 0.55.0，pydantic 2.14.4，pytest 9.2.0。

```
$ python -m pytest tests/ -q
17 passed in 0.61s
```

题目点名的两个场景：

1. **同刻解停 vs 隔离**（`test_same_moment_unpause_beats_isolation`、
   `test_same_moment_explicit_zero_duration_unpause`）：暂停到期（或同刻 `duration=0`）
   恰好撞上阈值时刻时不隔离，积压在该刻全部发出。
2. **隔离后恢复**（`test_isolation_drops_backlog_and_new_arrivals_then_recovers`）：
   t=10 隔离并丢弃积压，隔离期间 t=15 的新包丢弃；暂停 t=12 到期、静默 t=15 期满，
   t=15 恢复，t=30 的新包正常发出。

另覆盖：正时长暂停重算静默（恢复推迟到 t=17）、零时长暂停不重算静默、
新暂停覆盖剩余时长、连续计时清零与重启、另一队列隔离期间照常转发、
终点保留待发、终点输入被处理、超长间隔事件跳变、422 校验。

`examples/sample_request.json` 的实测结果：队列 0 在 t=10 隔离、t=15 恢复，
p0/p1 作为积压丢弃、p2 在隔离期间丢弃，p3(t=38)/p4(t=40) 恢复后发出；
队列 1 的 q0 在 t=2 正常发出。

## 六、余项与限制

- 本沙箱未安装 Docker 守护进程，`Dockerfile` 与 `docker-compose.yml` 已按标准
  python:3.11-slim 镜像编写但**未在本机构建验证**；已用本地 uvicorn 实测等价启动链路
  （`/health`、`/openapi.json`、`POST /simulate` 均 200）。
- 模型固定为同一出口两条队列（`queue` 仅接受 0/1）；如需 N 条队列可放开枚举，
  引擎本身按 `states` 列表泛化，改动只在模型层。
- 时间支持浮点，比较带 `1e-9` 容差；未做报文长度/带宽建模，报文发出不占线速时间，
  即同刻可按 FIFO 批量发出。
