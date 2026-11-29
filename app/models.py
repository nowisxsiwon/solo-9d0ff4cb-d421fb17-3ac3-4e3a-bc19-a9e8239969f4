"""请求/响应数据模型（Pydantic v2）。"""

from pydantic import BaseModel, Field, model_validator


class PacketIn(BaseModel):
    """一个入队报文。"""

    id: str = Field(..., min_length=1, description="报文唯一标识")
    queue: int = Field(..., ge=0, le=1, description="优先级队列编号：0 或 1")
    enqueue_time: float = Field(..., ge=0, description="入队时刻（与其他时间字段同单位）")


class PauseIn(BaseModel):
    """一次 PFC 暂停记录。duration=0 表示解除该队列暂停。"""

    queue: int = Field(..., ge=0, le=1)
    time: float = Field(..., ge=0, description="暂停记录到达时刻")
    duration: float = Field(..., ge=0, description="暂停时长；新记录覆盖剩余时长，填 0 解除")


class SimulationRequest(BaseModel):
    threshold: float = Field(..., gt=0, description="阻塞隔离阈值：连续受暂停限制满该时长才隔离")
    silence: float = Field(..., ge=0, description="恢复静默期：隔离后静默满该时长且无暂停才恢复")
    end: float = Field(..., gt=0, description="演练终点时刻，处理到该刻为止（含该刻的输入）")
    packets: list[PacketIn] = Field(default_factory=list)
    pauses: list[PauseIn] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_semantics(self) -> "SimulationRequest":
        seen: set[str] = set()
        for p in self.packets:
            if p.id in seen:
                raise ValueError(f"报文 id 重复: {p.id}")
            seen.add(p.id)
            if p.enqueue_time > self.end:
                raise ValueError(
                    f"报文 {p.id} 的入队时刻 {p.enqueue_time} 晚于演练终点 {self.end}"
                )
        for z in self.pauses:
            if z.time > self.end:
                raise ValueError(
                    f"队列 {z.queue} 在 {z.time} 的暂停记录晚于演练终点 {self.end}"
                )
        return self


class StreamSimulationParams(BaseModel):
    """GET /simulate/stream 的查询参数；时间为整数毫秒。"""

    filename: str = Field(..., min_length=1, max_length=255, description="归档目录下的 NDJSON 文件名")
    threshold: int = Field(..., gt=0, description="阻塞隔离阈值（整数毫秒，>0）")
    silence: int = Field(..., ge=0, description="恢复静默期（整数毫秒，≥0）")
    end: int = Field(..., gt=0, description="演练终点（整数毫秒，>0）")


class SentItem(BaseModel):
    packet_id: str
    time: float


class DroppedItem(BaseModel):
    packet_id: str
    time: float
    reason: str = Field(
        ...,
        description="isolation_backlog=隔离时刻丢弃的积压；isolated=隔离期间到达的新包",
    )


class QueueResult(BaseModel):
    queue: int
    sent: list[SentItem]
    dropped: list[DroppedItem]
    pending: list[str] = Field(..., description="终点当刻仍待发的报文 id（按入队顺序）")
    isolation_times: list[float]
    recovery_times: list[float]


class TransitionEvent(BaseModel):
    queue: int
    time: float


class SimulationResponse(BaseModel):
    end: float
    queues: list[QueueResult]
    isolations: list[TransitionEvent]
    recoveries: list[TransitionEvent]
    summary: dict[str, int]
