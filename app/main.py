"""FastAPI 入口：PFC 看门狗双优先级队列演练。

启动后访问：
  - Swagger 试跑：/docs
  - 健康检查：  /health
  - 批量演练：  POST /simulate
  - 流式回放：  GET  /simulate/stream
"""

import json
from typing import Annotated, Iterator

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import StreamingResponse

from .engine import simulate
from .models import SimulationRequest, SimulationResponse, StreamSimulationParams
from .replay import (
    ArchiveFilenameError,
    ArchiveNotFoundError,
    iter_file_lines,
    replay_events,
    resolve_archive,
)

app = FastAPI(
    title="PFC 看门狗双优先级队列演练",
    version="1.1.0",
    description=(
        "对同一出口的两条优先级队列做离散事件演练：提交带时间戳的入队和暂停记录，"
        "设定阻塞阈值、恢复静默期和演练终点，观察报文发出/丢弃/待发以及隔离、恢复时刻。"
        "长间隔按事件跳变推进，不逐毫秒扫描。"
        "GET /simulate/stream 可从只读挂载目录按行回放 NDJSON 归档并逐条流式返回判定结果。"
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

STREAM_EXAMPLE: dict = {
    "filename": "sample_archive.ndjson",
    "threshold": 10,
    "silence": 5,
    "end": 100,
}


def _event_stream(handle, params: StreamSimulationParams) -> Iterator[bytes]:
    """判定出一条就编码一行回传一条，不等整份文件读完、不攒批。"""

    events = replay_events(
        iter_file_lines(handle),
        threshold=params.threshold,
        silence=params.silence,
        end=params.end,
    )
    try:
        for event in events:
            yield (
                json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n"
            ).encode("utf-8")
    finally:
        events.close()
        handle.close()


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/simulate", response_model=SimulationResponse)
def run_simulation(req: SimulationRequest) -> dict:
    """执行一次完整演练并返回各队列的发出、丢弃、待发明细与状态变迁时刻。"""
    return simulate(req)


@app.get(
    "/simulate/stream",
    response_class=StreamingResponse,
    responses={
        200: {
            "content": {
                "application/x-ndjson": {
                    "schema": {"type": "string"},
                    "example": (
                        '{"type":"sent","queue":0,"packet_id":"p3","time":30}\n'
                        '{"type":"done","end":100,"lines":12,"counts":{}}\n'
                    ),
                }
            },
            "description": "逐行 NDJSON 事件；坏行以 error 记录收尾。",
        },
        400: {"description": "filename 不是归档目录下的裸文件名"},
        404: {"description": "归档文件不存在"},
        422: {"description": "查询参数校验失败"},
    },
)
def stream_simulation(
    params: Annotated[StreamSimulationParams, Query()],
) -> StreamingResponse:
    """从只读挂载目录流式回放 NDJSON：逐行读取、同刻整组判定、判定即回传。"""

    try:
        path = resolve_archive(params.filename)
    except ArchiveFilenameError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except ArchiveNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    # 在返回响应前打开文件，确保文件错误还能以 4xx 表达；读取本身在流中逐行进行。
    try:
        handle = path.open("rb")
    except OSError as exc:
        raise HTTPException(status_code=404, detail=f"归档文件无法读取：{exc}") from exc

    return StreamingResponse(
        _event_stream(handle, params),
        media_type="application/x-ndjson",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@app.get("/")
def index() -> dict:
    return {
        "service": "pfc-watchdog-drill",
        "docs": "/docs",
        "example_payload": EXAMPLE_PAYLOAD,
        "stream_example": STREAM_EXAMPLE,
    }
