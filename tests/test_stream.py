"""流式 NDJSON 回放自测：同刻整组判定、逐条回传、坏行收尾与有界缓冲。"""

import io
import json

import pytest
from fastapi.testclient import TestClient

from app.engine import simulate
from app.main import app
from app.replay import (
    MAX_INPUT_GROUP,
    MAX_PENDING_PER_QUEUE,
    iter_file_lines,
    replay_events,
)
from tests.test_engine import build

client = TestClient(app)


def ndjson(records) -> bytes:
    return ("\n".join(json.dumps(r) for r in records) + "\n").encode("utf-8")


def collect(records, *, threshold=10, silence=5, end=100):
    return list(
        replay_events(
            iter_file_lines(io.BytesIO(ndjson(records))),
            threshold=threshold,
            silence=silence,
            end=end,
        )
    )


def make_archive(tmp_path, name, records):
    (tmp_path / name).write_bytes(ndjson(records))
    return tmp_path


SAMPLE = [
    {"type": "enqueue", "id": "p0", "queue": 0, "time": 0},
    {"type": "pause", "queue": 0, "time": 0, "duration": 12},
    {"type": "enqueue", "id": "q0", "queue": 1, "time": 2},
    {"type": "enqueue", "id": "p1", "queue": 0, "time": 4},
    {"type": "enqueue", "id": "p2", "queue": 0, "time": 15},
    {"type": "pause", "queue": 0, "time": 20, "duration": 3},
    {"type": "enqueue", "id": "p3", "queue": 0, "time": 30},
    {"type": "pause", "queue": 0, "time": 30, "duration": 8},
    {"type": "enqueue", "id": "p4", "queue": 0, "time": 40},
]


def test_sample_replay_streams_sent_dropped_isolate_recover_then_done():
    events = collect(SAMPLE, threshold=10, silence=5, end=100)
    assert events == [
        {"type": "sent", "queue": 1, "packet_id": "q0", "time": 2},
        {"type": "isolated", "queue": 0, "time": 10},
        {"type": "dropped", "queue": 0, "packet_id": "p0", "time": 10, "reason": "isolation_backlog"},
        {"type": "dropped", "queue": 0, "packet_id": "p1", "time": 10, "reason": "isolation_backlog"},
        {"type": "dropped", "queue": 0, "packet_id": "p2", "time": 15, "reason": "isolated"},
        {"type": "recovered", "queue": 0, "time": 15},
        {"type": "sent", "queue": 0, "packet_id": "p3", "time": 38},
        {"type": "sent", "queue": 0, "packet_id": "p4", "time": 40},
        {
            "type": "done",
            "end": 100,
            "lines": 9,
            "counts": {"sent": 3, "dropped": 3, "pending": 0, "isolated": 1, "recovered": 1},
        },
    ]


def test_events_are_yielded_before_source_is_exhausted():
    """真正的流式：源只提供到某一时刻的行，首条事件就必须已经产出。"""
    encoded = [json.dumps(r).encode() + b"\n" for r in SAMPLE]
    consumed = []

    def source():
        for line_no, raw in enumerate(encoded, 1):
            consumed.append(line_no)
            yield line_no, raw

    gen = replay_events(source(), threshold=10, silence=5, end=100)
    first = next(gen)
    assert first == {"type": "sent", "queue": 1, "packet_id": "q0", "time": 2}
    # 首条事件在读到 t=4 的行（第 4 行）时即可判定，无需读完 9 行。
    assert consumed == [1, 2, 3, 4]


def test_same_moment_group_is_not_judged_until_next_time_seen():
    """同一时刻的后续行读到前不判定；读齐后按“先入队、后暂停”统一处理。"""
    encoded = [
        b'{"type":"enqueue","id":"a","queue":0,"time":0}\n',
        b'{"type":"pause","queue":0,"time":0,"duration":20}\n',
        b'{"type":"enqueue","id":"b","queue":0,"time":5}\n',
        b'{"type":"enqueue","id":"c","queue":0,"time":100}\n',
    ]
    consumed = []

    def source():
        for line_no, raw in enumerate(encoded, 1):
            consumed.append(line_no)
            yield line_no, raw

    gen = replay_events(source(), threshold=10, silence=5, end=100)
    first = next(gen)
    # t=0 的入队与暂停必须一起确认后才知道 a 会被暂停；t=5 那组也要读到更晚的
    # 第 4 行才确认读齐，因此首条事件（t=10 达阈值）在第 4 行读入后立即产出。
    assert first == {"type": "isolated", "queue": 0, "time": 10}
    assert consumed == [1, 2, 3, 4]
    rest = list(gen)
    assert {"type": "sent", "queue": 0, "packet_id": "c", "time": 100} in rest


def test_same_moment_ties_follow_enqueue_then_pause_order_not_file_order():
    """归档里暂停行可以排在同一刻入队行之前，语义仍是先入队。"""
    records = [
        {"type": "pause", "queue": 0, "time": 0, "duration": 10},
        {"type": "enqueue", "id": "a", "queue": 0, "time": 0},
        {"type": "enqueue", "id": "z", "queue": 1, "time": 100},
    ]
    events = collect(records, threshold=10, silence=5, end=100)
    # t=0 先入队 a 再暂停，因此 a 待发；t=10 暂停到期与阈值同刻 => 先解停，不隔离，发出 a。
    assert {"type": "sent", "queue": 0, "packet_id": "a", "time": 10} in events
    assert not [e for e in events if e["type"] == "isolated"]


def test_pending_at_end_is_streamed_packet_by_packet():
    records = [
        {"type": "enqueue", "id": "a", "queue": 0, "time": 0},
        {"type": "pause", "queue": 0, "time": 0, "duration": 50},
        {"type": "enqueue", "id": "b", "queue": 0, "time": 1},
    ]
    events = collect(records, threshold=100, silence=5, end=20)
    assert events[-3:] == [
        {"type": "pending", "queue": 0, "packet_id": "a", "time": 20},
        {"type": "pending", "queue": 0, "packet_id": "b", "time": 20},
        {"type": "done", "end": 20, "lines": 3, "counts": {"sent": 0, "dropped": 0, "pending": 2, "isolated": 0, "recovered": 0}},
    ]


def test_bad_line_reports_line_number_and_stops():
    text = (
        b'{"type":"enqueue","id":"a","queue":0,"time":0}\n'
        b'{"type":"enqueue","id":"b","queue":0,"time":0}\n'
        b"not json\n"
        b'{"type":"enqueue","id":"c","queue":0,"time":2}\n'
    )
    events = list(
        replay_events(iter_file_lines(io.BytesIO(text)), threshold=10, silence=5, end=100)
    )
    # 前两行同刻组尚未确认，坏行使整组作废；不输出 done，也不处理后续行。
    assert len(events) == 1
    assert events[0]["type"] == "error"
    assert events[0]["line"] == 3
    assert events[0]["lines_read"] == 3
    assert "JSON 解析失败" in events[0]["message"]


def test_bad_line_after_confirmed_group_keeps_earlier_events():
    text = ndjson(SAMPLE[:4]) + b'{"type":"enqueue"}\n' + ndjson(SAMPLE[4:])
    events = list(
        replay_events(iter_file_lines(io.BytesIO(text)), threshold=10, silence=5, end=100)
    )
    assert events[0] == {"type": "sent", "queue": 1, "packet_id": "q0", "time": 2}
    assert events[-1]["type"] == "error"
    assert events[-1]["line"] == 5
    assert not any(e["type"] == "done" for e in events)


@pytest.mark.parametrize(
    "bad",
    [
        b'{"type":"enqueue","id":"a","queue":0}\n',
        b'{"type":"enqueue","id":"a","queue":2,"time":0}\n',
        b'{"type":"enqueue","id":"a","queue":0,"time":1.5}\n',
        b'{"type":"enqueue","id":"a","queue":0,"time":-1}\n',
        b'{"type":"pause","queue":0,"time":0,"duration":"5"}\n',
        b'{"type":"enqueue","id":"","queue":0,"time":0}\n',
        b'{"type":"enqueue","id":"a","queue":true,"time":0}\n',
        b"[]\n",
        b"\n",
        b'{"type":"enqueue","id":"a","queue":0,"time":0}\xff\n',
    ],
)
def test_malformed_variants_all_end_with_error(bad):
    events = list(
        replay_events(iter_file_lines(io.BytesIO(bad)), threshold=10, silence=5, end=100)
    )
    assert len(events) == 1 and events[0]["type"] == "error"
    assert events[0]["line"] == 1


def test_time_after_end_is_error_and_earlier_groups_already_streamed():
    records = SAMPLE + [{"type": "enqueue", "id": "late", "queue": 0, "time": 101}]
    events = collect(records, threshold=10, silence=5, end=100)
    assert events[-1]["type"] == "error"
    assert events[-1]["line"] == len(records)
    assert "晚于演练终点" in events[-1]["message"]
    # 终点内的包 p3/p4 已按判定逐条回传。
    assert {"type": "sent", "queue": 0, "packet_id": "p4", "time": 40} in events


def test_time_regression_is_error():
    records = [
        {"type": "enqueue", "id": "a", "queue": 0, "time": 5},
        {"type": "enqueue", "id": "b", "queue": 0, "time": 4},
    ]
    events = collect(records)
    assert events == [
        {
            "type": "error",
            "line": 2,
            "message": "时间回退：4 早于上一条输入时刻 5",
            "lines_read": 2,
        }
    ]


def test_same_moment_input_group_limit_is_enforced():
    record = {"type": "pause", "queue": 0, "time": 0, "duration": 0}
    events = collect([record] * (MAX_INPUT_GROUP + 1), end=100)
    assert events[-1]["type"] == "error"
    assert events[-1]["line"] == MAX_INPUT_GROUP + 1
    assert "同刻输入超过缓冲上限" in events[-1]["message"]


def test_pending_backlog_limit_is_enforced():
    # 每条入队独占一个时刻，避开同刻组上限，专门验证待发积压上限。
    records = [
        {"type": "pause", "queue": 0, "time": 0, "duration": 100_000},
        *[
            {"type": "enqueue", "id": f"p{i}", "queue": 0, "time": i + 1}
            for i in range(MAX_PENDING_PER_QUEUE + 1)
        ],
    ]
    events = collect(records, threshold=1_000_000, silence=5, end=200_000)
    assert events[-1]["type"] == "error"
    assert events[-1]["line"] == MAX_PENDING_PER_QUEUE + 2
    assert "待发积压超过上限" in events[-1]["message"]


def test_streaming_matches_batch_engine_on_sample():
    """同一份样例在两条引擎上的发出/丢弃/隔离/恢复集合一致。"""
    batch = simulate(
        build(
            10,
            5,
            100,
            packets=[
                {"id": "p0", "queue": 0, "enqueue_time": 0},
                {"id": "p1", "queue": 0, "enqueue_time": 4},
                {"id": "q0", "queue": 1, "enqueue_time": 2},
                {"id": "p2", "queue": 0, "enqueue_time": 15},
                {"id": "p3", "queue": 0, "enqueue_time": 30},
                {"id": "p4", "queue": 0, "enqueue_time": 40},
            ],
            pauses=[
                {"queue": 0, "time": 0, "duration": 12},
                {"queue": 0, "time": 20, "duration": 3},
                {"queue": 0, "time": 30, "duration": 8},
            ],
        )
    )
    events = collect(SAMPLE)
    stream_sent = sorted((e["packet_id"], e["time"]) for e in events if e["type"] == "sent")
    stream_dropped = sorted(
        (e["packet_id"], e["time"], e["reason"]) for e in events if e["type"] == "dropped"
    )
    batch_sent = sorted((x["packet_id"], x["time"]) for q in batch["queues"] for x in q["sent"])
    batch_dropped = sorted(
        (x["packet_id"], x["time"], x["reason"]) for q in batch["queues"] for x in q["dropped"]
    )
    assert stream_sent == batch_sent
    assert stream_dropped == batch_dropped


# ---------- HTTP 流式接口 ----------


def test_stream_endpoint_returns_ndjson_lines(tmp_path, monkeypatch):
    make_archive(tmp_path, "sample.ndjson", SAMPLE)
    monkeypatch.setenv("PFC_ARCHIVE_DIR", str(tmp_path))
    with client.stream(
        "GET",
        "/simulate/stream",
        params={"filename": "sample.ndjson", "threshold": 10, "silence": 5, "end": 100},
    ) as r:
        assert r.status_code == 200
        assert r.headers["content-type"].startswith("application/x-ndjson")
        lines = [json.loads(line) for line in r.iter_lines() if line]
    assert lines[-1]["type"] == "done"
    assert lines[0] == {"type": "sent", "queue": 1, "packet_id": "q0", "time": 2}


def test_stream_endpoint_bad_line_returns_error_record_as_200(tmp_path, monkeypatch):
    make_archive(tmp_path, "broken.ndjson", SAMPLE[:3])
    with (tmp_path / "broken.ndjson").open("ab") as fh:
        fh.write(b"oops\n")
    monkeypatch.setenv("PFC_ARCHIVE_DIR", str(tmp_path))
    with client.stream(
        "GET",
        "/simulate/stream",
        params={"filename": "broken.ndjson", "threshold": 10, "silence": 5, "end": 100},
    ) as r:
        assert r.status_code == 200
        lines = [json.loads(line) for line in r.iter_lines() if line]
    assert lines[-1]["type"] == "error"
    assert lines[-1]["line"] == 4


def test_stream_endpoint_rejects_traversal_and_missing_file(tmp_path, monkeypatch):
    make_archive(tmp_path, "sample.ndjson", SAMPLE)
    monkeypatch.setenv("PFC_ARCHIVE_DIR", str(tmp_path))
    params = {"threshold": 10, "silence": 5, "end": 100}
    r = client.get("/simulate/stream", params={**params, "filename": "../etc/passwd"})
    assert r.status_code == 400
    r = client.get("/simulate/stream", params={**params, "filename": "nope.ndjson"})
    assert r.status_code == 404


def test_stream_endpoint_validates_integer_params(tmp_path, monkeypatch):
    make_archive(tmp_path, "sample.ndjson", SAMPLE)
    monkeypatch.setenv("PFC_ARCHIVE_DIR", str(tmp_path))
    r = client.get(
        "/simulate/stream",
        params={"filename": "sample.ndjson", "threshold": 0, "silence": 5, "end": 100},
    )
    assert r.status_code == 422
    r = client.get(
        "/simulate/stream",
        params={"filename": "sample.ndjson", "threshold": 10, "silence": 5, "end": 100.5},
    )
    assert r.status_code == 422
