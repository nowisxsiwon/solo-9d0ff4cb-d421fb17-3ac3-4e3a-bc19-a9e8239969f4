"""FastAPI 入口：PFC 看门狗双优先级队列演练。

启动后访问：
  - Swagger 试跑：/docs
  - 健康检查：  /health
  - 演练接口：  POST /simulate
"""

from fastapi import FastAPI

from .engine import simulate
from .models import SimulationRequest, SimulationResponse

app = FastAPI(
    title="PFC 看门狗双优先级队列演练",
    version="1.0.0",
    description=(
        "对同一出口的两条优先级队列做离散事件演练：提交带时间戳的入队和暂停记录，"
        "设定阻塞阈值、恢复静默期和演练终点，观察报文发出/丢弃/待发以及隔离、恢复时刻。"
        "长间隔按事件跳变推进，不逐毫秒扫描。"
    ),
)

EXAMPLE_PAYLOAD: dict = {
    "threshold": 10,
    "silence": 5,
    "end": 100,
    "packets": [
        {"id": "p0", "queue": 0, "enqueue_time": 0},
        {"id": "p1", "queue": 0, "enqueue_time": 4},
        {"id": "q0", "queue": 1, "enqueue_time": 2},
        {"id": "p2", "queue": 0, "enqueue_time": 15},
        {"id": "p3", "queue": 0, "enqueue_time": 30},
        {"id": "p4", "queue": 0, "enqueue_time": 40},
    ],
    "pauses": [
        {"queue": 0, "time": 0, "duration": 12},
        {"queue": 0, "time": 20, "duration": 3},
        {"queue": 0, "time": 30, "duration": 8},
    ],
}


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/simulate", response_model=SimulationResponse)
def run_simulation(req: SimulationRequest) -> dict:
    """执行一次完整演练并返回各队列的发出、丢弃、待发明细与状态变迁时刻。"""
    return simulate(req)


@app.get("/")
def index() -> dict:
    return {
        "service": "pfc-watchdog-drill",
        "docs": "/docs",
        "example_payload": EXAMPLE_PAYLOAD,
    }
