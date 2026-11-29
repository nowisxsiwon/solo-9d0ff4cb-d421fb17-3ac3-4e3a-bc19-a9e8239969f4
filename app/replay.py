"""NDJSON 归档回放：增量、有界的 PFC 看门狗演练。

设计要点
========
1. 日志逐行读取，时间非递减；同一时刻的记录先攒成一组，读齐后才统一更新状态并判定，
   因此“同刻先入队、后暂停”的语义与批量引擎一致。
2. 同刻组只在读到**更晚时刻的有效行**或 EOF 后才判定；坏行会让当前尚未判定的同刻组
   整体作废，避免用不完整的同刻输入做判定。
3. 判定产生的发出/丢弃/隔离/恢复事件由生成器逐条 yield，引擎与路由都不持有结果列表，
   任一时刻驻留的结果事件不超过 1 条；输入组、各队列待发积压都有固定条数上限。
4. 只有整份日志读完并处理到 end 当刻，才输出 done；任何坏行只输出带行号的 error 并结束。
5. 报文 id 唯一由归档保证；本模块不建全局 id 集合，避免内存随日志长度增长。
"""

from __future__ import annotations

import json
import os
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO, Iterable, Iterator

# ---------- 固定上限 ----------

#: 单行 NDJSON（含行尾换行）的最大字节数。
MAX_LINE_BYTES = 64 * 1024
#: 同一时刻最多暂存的输入记录条数；读齐该组后才判定。
MAX_INPUT_GROUP = 10_000
#: 每个队列待发积压的最大条数；超过则按错误行结束，绝不无限增长。
MAX_PENDING_PER_QUEUE = 10_000
# 实际驻留的输入记录还包含“正在判断是否同刻”的那一行，故峰值 ≤ MAX_INPUT_GROUP + 1。

_ALLOWED_TYPES = ("enqueue", "pause")


class ReplayError(Exception):
    """带行号的可回放错误。"""

    def __init__(self, line: int, message: str) -> None:
        super().__init__(message)
        self.line = line
        self.message = message


class ArchiveFilenameError(ValueError):
    """文件名不是挂载目录下的裸文件名。"""


class ArchiveNotFoundError(FileNotFoundError):
    """归档文件不存在或不是普通文件。"""


@dataclass(frozen=True)
class Record:
    """一条已校验的输入记录。"""

    line: int
    kind: str  # enqueue / pause
    queue: int
    time: int
    packet_id: str | None = None
    duration: int | None = None


def _is_int(value: object) -> bool:
    # bool 是 int 的子类，但 false/true 不是合法毫秒数或队列号。
    return isinstance(value, int) and not isinstance(value, bool)


def parse_record(raw: bytes, line: int) -> Record:
    """解析并校验一行 NDJSON；任何问题都抛带行号的 ReplayError。"""

    if len(raw) > MAX_LINE_BYTES:
        raise ReplayError(line, f"单行超过上限 {MAX_LINE_BYTES} 字节")

    if not raw.strip():
        raise ReplayError(line, "空行不是合法输入记录")

    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ReplayError(line, f"不是合法 UTF-8：{exc.reason}（字节偏移 {exc.start}）") from exc

    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ReplayError(line, f"JSON 解析失败：{exc.msg}（行内第 {exc.colno} 列）") from exc

    if not isinstance(obj, dict):
        raise ReplayError(line, "每行必须是 JSON 对象")

    kind = obj.get("type")
    if kind not in _ALLOWED_TYPES:
        raise ReplayError(
            line, f"type 必须是 {' / '.join(_ALLOWED_TYPES)}，实际为 {kind!r}"
        )

    queue = obj.get("queue")
    if not _is_int(queue) or queue not in (0, 1):
        raise ReplayError(line, f"queue 必须是整数 0 或 1，实际为 {queue!r}")

    time = obj.get("time")
    if not _is_int(time) or time < 0:
        raise ReplayError(line, f"time 必须是非负整数毫秒，实际为 {time!r}")

    if kind == "enqueue":
        packet_id = obj.get("id")
        if not isinstance(packet_id, str) or not packet_id:
            raise ReplayError(line, f"id 必须是非空字符串，实际为 {packet_id!r}")
        return Record(line=line, kind=kind, queue=queue, time=time, packet_id=packet_id)

    duration = obj.get("duration")
    if not _is_int(duration) or duration < 0:
        raise ReplayError(line, f"duration 必须是非负整数毫秒，实际为 {duration!r}")
    return Record(line=line, kind=kind, queue=queue, time=time, duration=duration)


def archive_dir() -> Path:
    """归档目录，默认 /data（Docker Compose 以只读方式挂载样例）。"""

    return Path(os.environ.get("PFC_ARCHIVE_DIR", "/data"))


def resolve_archive(filename: str, root: Path | None = None) -> Path:
    """只允许读取归档目录下的裸文件名，阻止路径穿越与目录外符号链接。"""

    if (
        not filename
        or filename in (".", "..")
        or "/" in filename
        or "\\" in filename
        or "\x00" in filename
    ):
        raise ArchiveFilenameError("filename 必须是归档目录下的裸文件名")

    base = (root if root is not None else archive_dir()).resolve()
    path = (base / filename).resolve()
    try:
        path.relative_to(base)
    except ValueError as exc:
        raise ArchiveFilenameError("filename 解析后越出归档目录") from exc

    if not path.is_file():
        raise ArchiveNotFoundError(f"归档文件不存在或不是普通文件：{filename}")
    return path


def iter_file_lines(handle: BinaryIO, after_line: int = 0) -> Iterator[tuple[int, bytes]]:
    """按行读取二进制文件，单行读取量有上限；超长行按带行号错误结束。"""

    line_no = after_line
    while True:
        raw = handle.readline(MAX_LINE_BYTES + 1)
        if not raw:
            return
        line_no += 1
        if len(raw) > MAX_LINE_BYTES and not raw.endswith(b"\n"):
            raise ReplayError(line_no, f"单行超过上限 {MAX_LINE_BYTES} 字节")
        yield line_no, raw


@dataclass
class _QState:
    queue: int
    pending: deque[str] = field(default_factory=deque)
    pause_until: int | None = None
    isolated: bool = False
    streak_start: int | None = None
    silence_until: int | None = None


class ReplayEngine:
    """与批量引擎同口径的增量状态机；所有时间均为整数毫秒。"""

    def __init__(self, threshold: int, silence: int, end: int) -> None:
        if threshold <= 0 or silence < 0 or end <= 0:
            raise ValueError("threshold>0、silence>=0、end>0 必须成立")
        self.threshold = threshold
        self.silence = silence
        self.end = end
        self.states = [_QState(queue=0), _QState(queue=1)]
        self.cur = 0
        self.last_input_time: int | None = None
        self.counts = {
            "sent": 0,
            "dropped": 0,
            "pending": 0,
            "isolated": 0,
            "recovered": 0,
        }

    # ---------- 输入应用 ----------

    def _apply_enqueue(self, rec: Record) -> None:
        q = self.states[rec.queue]
        if len(q.pending) >= MAX_PENDING_PER_QUEUE:
            raise ReplayError(
                rec.line,
                f"队列 {q.queue} 待发积压超过上限 {MAX_PENDING_PER_QUEUE} 条，回放终止",
            )
        q.pending.append(rec.packet_id)
        # 入队时若已处于暂停：积压从空变非空，连续受限计时从此刻起算。
        if (
            not q.isolated
            and q.pause_until is not None
            and q.streak_start is None
            and len(q.pending) == 1
        ):
            q.streak_start = rec.time

    def _apply_pause(self, rec: Record) -> None:
        q = self.states[rec.queue]
        assert rec.duration is not None
        if rec.duration > 0:
            q.pause_until = rec.time + rec.duration  # 覆盖剩余暂停时长
            if q.isolated:
                q.silence_until = rec.time + self.silence
            elif q.pending and q.streak_start is None:
                q.streak_start = rec.time
        else:
            q.pause_until = None
            if not q.isolated:
                q.streak_start = None

    # ---------- 判定与事件 ----------

    def _next_internal(self) -> int | None:
        """严格晚于 cur 的下一个内部事件时刻（暂停到期/达阈值/静默期满）。"""

        candidates: list[int] = []
        for q in self.states:
            if not q.isolated:
                if q.pause_until is not None and q.pause_until > self.cur:
                    candidates.append(q.pause_until)
                if q.pending and q.pause_until is not None and q.streak_start is not None:
                    threshold_at = q.streak_start + self.threshold
                    if threshold_at > self.cur and q.pause_until > self.cur:
                        candidates.append(threshold_at)
            else:
                if q.pause_until is not None and q.pause_until > self.cur:
                    candidates.append(q.pause_until)
                if q.silence_until is not None and q.silence_until > self.cur:
                    candidates.append(q.silence_until)
        return min(candidates) if candidates else None

    def _evaluate_one(self, q: _QState, t: int) -> Iterator[dict]:
        # 1) 暂停自然到期优先：同刻撞阈值时按“已解停”处理，不隔离。
        if q.pause_until is not None and t >= q.pause_until:
            q.pause_until = None
            q.streak_start = None

        # 2) 隔离判定：有积压且连续受暂停限制满阈值。
        if (
            not q.isolated
            and q.pending
            and q.pause_until is not None
            and q.streak_start is not None
            and t - q.streak_start >= self.threshold
        ):
            q.isolated = True
            q.streak_start = None
            q.silence_until = t + self.silence
            self.counts["isolated"] += 1
            yield {"type": "isolated", "queue": q.queue, "time": t}
            while q.pending:
                packet_id = q.pending.popleft()
                self.counts["dropped"] += 1
                yield {
                    "type": "dropped",
                    "queue": q.queue,
                    "packet_id": packet_id,
                    "time": t,
                    "reason": "isolation_backlog",
                }

        # 3) 隔离期间的新包一律丢弃。
        if q.isolated:
            while q.pending:
                packet_id = q.pending.popleft()
                self.counts["dropped"] += 1
                yield {
                    "type": "dropped",
                    "queue": q.queue,
                    "packet_id": packet_id,
                    "time": t,
                    "reason": "isolated",
                }

        # 4) 暂停已结束且静默期满才恢复。
        if (
            q.isolated
            and (q.pause_until is None or t >= q.pause_until)
            and q.silence_until is not None
            and t >= q.silence_until
        ):
            q.isolated = False
            q.silence_until = None
            q.streak_start = None
            self.counts["recovered"] += 1
            yield {"type": "recovered", "queue": q.queue, "time": t}

        # 5) 未暂停且未隔离：积压按 FIFO 全部发出。
        if not q.isolated and q.pause_until is None:
            while q.pending:
                packet_id = q.pending.popleft()
                self.counts["sent"] += 1
                yield {
                    "type": "sent",
                    "queue": q.queue,
                    "packet_id": packet_id,
                    "time": t,
                }

    def _evaluate_all(self, t: int) -> Iterator[dict]:
        for q in self.states:
            yield from self._evaluate_one(q, t)

    def advance_before(self, t: int) -> Iterator[dict]:
        """把严格早于输入时刻 t 的内部事件全部跳变处理完。"""

        while True:
            nxt = self._next_internal()
            if nxt is None or nxt >= t or nxt > self.end or nxt <= self.cur:
                return
            self.cur = nxt
            yield from self._evaluate_all(nxt)

    def process_group(self, t: int, records: list[Record]) -> Iterator[dict]:
        """应用同一时刻的全部输入，再统一判定。"""

        if not records:
            return
        if t > self.end:
            raise ReplayError(records[0].line, f"时刻 {t} 晚于演练终点 {self.end}")
        if self.last_input_time is not None and t < self.last_input_time:
            raise ReplayError(
                records[0].line,
                f"时间回退：{t} 早于上一条输入时刻 {self.last_input_time}",
            )

        yield from self.advance_before(t)
        # 同刻先列入队、再列暂停，与批量引擎的排序口径一致。
        for rec in records:
            if rec.kind == "enqueue":
                self._apply_enqueue(rec)
        for rec in records:
            if rec.kind == "pause":
                self._apply_pause(rec)
        yield from self._evaluate_all(t)
        self.cur = t
        self.last_input_time = t

    def finish(self, lines_read: int) -> Iterator[dict]:
        """处理到 end 当刻，逐包回传待发积压，最后输出 done。"""

        while True:
            nxt = self._next_internal()
            if nxt is None or nxt > self.end or nxt <= self.cur:
                break
            self.cur = nxt
            yield from self._evaluate_all(nxt)

        self.cur = self.end
        yield from self._evaluate_all(self.end)

        for q in self.states:
            while q.pending:
                packet_id = q.pending.popleft()
                self.counts["pending"] += 1
                yield {
                    "type": "pending",
                    "queue": q.queue,
                    "packet_id": packet_id,
                    "time": self.end,
                }

        yield {
            "type": "done",
            "end": self.end,
            "lines": lines_read,
            "counts": dict(self.counts),
        }


def replay_events(
    source: Iterable[tuple[int, bytes]],
    *,
    threshold: int,
    silence: int,
    end: int,
) -> Iterator[dict]:
    """把逐行字节流回放成事件流；所有异常都收束为一条带行号的 error 记录。"""

    engine = ReplayEngine(threshold=threshold, silence=silence, end=end)
    group_time: int | None = None
    group: list[Record] = []
    last_time: int | None = None
    lines_read = 0

    def take_group() -> Iterator[dict]:
        nonlocal group_time, group
        if group_time is None or not group:
            return
        t = group_time
        records = group
        # 先清空引用：即使 process_group 中途报错，也不会被重复回放。
        group_time = None
        group = []
        yield from engine.process_group(t, records)

    try:
        for line_no, raw in source:
            lines_read = line_no
            try:
                rec = parse_record(raw, line_no)
            except ReplayError:
                # 坏行所属的同刻组无法确认是否读齐，整体作废。
                group_time = None
                group = []
                raise

            if last_time is not None and rec.time < last_time:
                # 时间回退说明上一同刻组的完整性无法确认，整组作废。
                group_time = None
                group = []
                raise ReplayError(
                    line_no, f"时间回退：{rec.time} 早于上一条输入时刻 {last_time}"
                )

            if rec.time > end:
                # 该行时刻晚于终点：先回放已读齐的上一组，再按坏行结束。
                yield from take_group()
                raise ReplayError(line_no, f"时刻 {rec.time} 晚于演练终点 {end}")

            if group_time is None:
                yield from engine.advance_before(rec.time)
                group_time = rec.time
                group = [rec]
            elif rec.time == group_time:
                if len(group) >= MAX_INPUT_GROUP:
                    group_time = None
                    group = []
                    raise ReplayError(
                        line_no,
                        f"同刻输入超过缓冲上限 {MAX_INPUT_GROUP} 条，回放终止",
                    )
                group.append(rec)
            else:
                # 读到更晚时刻的有效行 => 上一组已读齐，先判定回放。
                yield from take_group()
                yield from engine.advance_before(rec.time)
                group_time = rec.time
                group = [rec]

            last_time = rec.time

        # 读完整份文件：回放最后一组，再推进到终点并收尾。
        yield from take_group()
        yield from engine.finish(lines_read)
    except ReplayError as exc:
        yield {
            "type": "error",
            "line": exc.line,
            "message": exc.message,
            "lines_read": max(lines_read, exc.line),
        }
