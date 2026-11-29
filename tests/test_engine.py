"""引擎级自测：重点覆盖同刻解停、隔离后恢复等边界语义。"""

import pytest

from app.engine import simulate
from app.models import PacketIn, PauseIn, SimulationRequest


def build(threshold, silence, end, packets=(), pauses=()):
    return SimulationRequest(
        threshold=threshold,
        silence=silence,
        end=end,
        packets=[PacketIn(**p) for p in packets],
        pauses=[PauseIn(**z) for z in pauses],
    )


def q0(result):
    return result["queues"][0]


def q1(result):
    return result["queues"][1]


def test_unpaused_packets_send_immediately():
    """未暂停且未隔离的包立即发出，发出时刻等于入队时刻。"""
    res = simulate(
        build(
            10, 5, 50,
            packets=[
                {"id": "a", "queue": 0, "enqueue_time": 3},
                {"id": "b", "queue": 1, "enqueue_time": 7},
            ],
        )
    )
    assert q0(res)["sent"] == [{"packet_id": "a", "time": 3}]
    assert q1(res)["sent"] == [{"packet_id": "b", "time": 7}]
    assert res["summary"] == {"sent": 2, "dropped": 0, "pending": 0}


def test_same_moment_unpause_beats_isolation():
    """自测①：暂停结束时刻恰好等于阈值时刻——同刻先解停，不隔离，积压全部发出。"""
    # t=0 入队并暂停 10；阈值 10 => 暂停到期与阈值撞车于 t=10。
    res = simulate(
        build(
            10, 5, 50,
            packets=[{"id": "a", "queue": 0, "enqueue_time": 0}],
            pauses=[{"queue": 0, "time": 0, "duration": 10}],
        )
    )
    q = q0(res)
    assert q["isolation_times"] == []
    assert q["recovery_times"] == []
    assert q["dropped"] == []
    assert q["sent"] == [{"packet_id": "a", "time": 10}]
    assert q["pending"] == []


def test_same_moment_explicit_zero_duration_unpause():
    """自测①变体：同刻输入 duration=0 的解除记录，且该刻本应达阈值——解除优先，不隔离。"""
    res = simulate(
        build(
            10, 5, 50,
            packets=[
                {"id": "a", "queue": 0, "enqueue_time": 0},
                {"id": "b", "queue": 0, "enqueue_time": 10},
            ],
            pauses=[
                {"queue": 0, "time": 0, "duration": 20},
                {"queue": 0, "time": 10, "duration": 0},
            ],
        )
    )
    q = q0(res)
    assert q["isolation_times"] == []
    # 同刻先应用输入（入队 b + 解停），统一判定时 a、b 一起发出。
    assert q["sent"] == [
        {"packet_id": "a", "time": 10},
        {"packet_id": "b", "time": 10},
    ]


def test_isolation_drops_backlog_and_new_arrivals_then_recovers():
    """自测②：满阈值隔离，积压与隔离期间新包被丢弃，静默期满且无暂停后恢复。"""
    res = simulate(
        build(
            10, 5, 100,
            packets=[
                {"id": "p0", "queue": 0, "enqueue_time": 0},
                {"id": "p1", "queue": 0, "enqueue_time": 4},
                {"id": "p2", "queue": 0, "enqueue_time": 15},  # 隔离期间到达
                {"id": "p3", "queue": 0, "enqueue_time": 30},  # 恢复后到达
            ],
            pauses=[{"queue": 0, "time": 0, "duration": 12}],
        )
    )
    q = q0(res)
    # t=10 连续受限满阈值 => 隔离，积压 p0/p1 被丢弃。
    assert q["isolation_times"] == [10]
    assert q["dropped"] == [
        {"packet_id": "p0", "time": 10, "reason": "isolation_backlog"},
        {"packet_id": "p1", "time": 10, "reason": "isolation_backlog"},
        {"packet_id": "p2", "time": 15, "reason": "isolated"},
    ]
    # 暂停 t=12 到期，静默 t=15 期满 => t=15 恢复（与 p2 同刻：先丢隔离包后恢复）。
    assert q["recovery_times"] == [15]
    assert q["sent"] == [{"packet_id": "p3", "time": 30}]
    assert q["pending"] == []


def test_silence_reset_by_positive_pause_during_isolation():
    """隔离期间收到正时长暂停 => 静默重新起算，恢复被推迟。"""
    # t=10 隔离（静默原应 t=15 满），t=12 来正时长暂停(duration=3, 至 t=15)
    # => 静默重算至 t=17；暂停 t=15 到期，t=17 才恢复。
    res = simulate(
        build(
            10, 5, 100,
            packets=[{"id": "a", "queue": 0, "enqueue_time": 0}],
            pauses=[
                {"queue": 0, "time": 0, "duration": 12},
                {"queue": 0, "time": 12, "duration": 3},
            ],
        )
    )
    q = q0(res)
    assert q["isolation_times"] == [10]
    assert q["recovery_times"] == [17]
    assert q["dropped"] == [
        {"packet_id": "a", "time": 10, "reason": "isolation_backlog"}
    ]


def test_zero_duration_pause_in_isolation_keeps_silence():
    """隔离期间 duration=0 的记录只解停，不重算静默。"""
    # t=10 隔离，静默 t=15 满；t=12 解停 => 仍在 t=15 恢复。
    res = simulate(
        build(
            10, 5, 100,
            packets=[{"id": "a", "queue": 0, "enqueue_time": 0}],
            pauses=[
                {"queue": 0, "time": 0, "duration": 12},
                {"queue": 0, "time": 12, "duration": 0},
            ],
        )
    )
    assert q0(res)["recovery_times"] == [15]


def test_other_queue_keeps_forwarding_during_isolation():
    """一个队列隔离不影响另一级：另一级照常转发。"""
    res = simulate(
        build(
            10, 5, 100,
            packets=[
                {"id": "a0", "queue": 0, "enqueue_time": 0},
                {"id": "b0", "queue": 1, "enqueue_time": 1},
                {"id": "b1", "queue": 1, "enqueue_time": 11},
                {"id": "b2", "queue": 1, "enqueue_time": 20},
            ],
            pauses=[{"queue": 0, "time": 0, "duration": 12}],
        )
    )
    assert q0(res)["isolation_times"] == [10]
    assert q1(res)["sent"] == [
        {"packet_id": "b0", "time": 1},
        {"packet_id": "b1", "time": 11},
        {"packet_id": "b2", "time": 20},
    ]
    assert q1(res)["dropped"] == []


def test_new_pause_overrides_remaining_duration():
    """新暂停覆盖剩余时长：缩短后提前到期，连续受限未满阈值，不隔离。"""
    # t=0 暂停至 20，t=5 被覆盖为 duration=3（至 t=8）；阈值 10。
    res = simulate(
        build(
            10, 5, 50,
            packets=[{"id": "a", "queue": 0, "enqueue_time": 0}],
            pauses=[
                {"queue": 0, "time": 0, "duration": 20},
                {"queue": 0, "time": 5, "duration": 3},
            ],
        )
    )
    q = q0(res)
    assert q["isolation_times"] == []
    assert q["sent"] == [{"packet_id": "a", "time": 8}]


def test_streak_resets_when_pause_clears_then_restarts():
    """暂停解除清空连续计时；再次暂停后有新包才重新累计。"""
    # 0~6 暂停（受限 6，未满 10）后解除；t=12 再暂停，t=13 来包，
    # 新连续计时从 13 起，t=23 才达阈值。
    res = simulate(
        build(
            10, 5, 60,
            packets=[
                {"id": "a", "queue": 0, "enqueue_time": 0},
                {"id": "b", "queue": 0, "enqueue_time": 13},
            ],
            pauses=[
                {"queue": 0, "time": 0, "duration": 6},
                {"queue": 0, "time": 12, "duration": 20},
            ],
        )
    )
    q = q0(res)
    assert q["sent"] == [{"packet_id": "a", "time": 6}]
    assert q["isolation_times"] == [23]
    assert q["dropped"] == [
        {"packet_id": "b", "time": 23, "reason": "isolation_backlog"}
    ]


def test_pending_retained_when_still_paused_at_end():
    """终点当刻仍被暂停的包保留为待发；处理含终点时刻。"""
    res = simulate(
        build(
            10, 5, 8,
            packets=[{"id": "a", "queue": 0, "enqueue_time": 0}],
            pauses=[{"queue": 0, "time": 0, "duration": 20}],
        )
    )
    q = q0(res)
    assert q["pending"] == ["a"]
    assert q["sent"] == [] and q["dropped"] == []
    assert res["end"] == 8


def test_long_interval_uses_event_jumps_not_millisecond_scan():
    """长间隔演练：终点在十亿单位后，事件稀疏也应瞬时完成且结果正确。"""
    res = simulate(
        build(
            10, 5, 1_000_000_000,
            packets=[
                {"id": "a", "queue": 0, "enqueue_time": 0},
                {"id": "b", "queue": 0, "enqueue_time": 999_999_999},
            ],
            pauses=[
                {"queue": 0, "time": 0, "duration": 12},
                {"queue": 0, "time": 999_999_999, "duration": 0},
            ],
        )
    )
    q = q0(res)
    assert q["isolation_times"] == [10]
    assert q["recovery_times"] == [15]
    # b 在 t=999999999 同刻解停后立即发出。
    assert q["sent"] == [{"packet_id": "b", "time": 999_999_999}]


def test_endpoint_input_is_processed():
    """恰在终点时刻提交的入队/暂停记录必须被处理。"""
    res = simulate(
        build(
            10, 5, 20,
            packets=[{"id": "a", "queue": 0, "enqueue_time": 20}],
        )
    )
    assert q0(res)["sent"] == [{"packet_id": "a", "time": 20}]


def test_validation_rejects_input_after_end_and_duplicate_id():
    with pytest.raises(Exception):
        SimulationRequest.model_validate(
            {
                "threshold": 10,
                "silence": 5,
                "end": 10,
                "packets": [{"id": "a", "queue": 0, "enqueue_time": 11}],
                "pauses": [],
            }
        )
    with pytest.raises(Exception):
        SimulationRequest.model_validate(
            {
                "threshold": 10,
                "silence": 5,
                "end": 10,
                "packets": [
                    {"id": "a", "queue": 0, "enqueue_time": 1},
                    {"id": "a", "queue": 0, "enqueue_time": 2},
                ],
                "pauses": [],
            }
        )
