"""API 级自测：/docs 所需的 FastAPI 路由与校验。"""

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health_and_index():
    assert client.get("/health").json() == {"status": "ok"}
    payload = client.get("/").json()
    assert payload["service"] == "pfc-watchdog-drill"
    assert "example_payload" in payload


def test_openapi_available_for_docs():
    spec = client.get("/openapi.json").json()
    assert spec["info"]["title"] == "PFC 看门狗双优先级队列演练"
    assert "/simulate" in spec["paths"]


def test_simulate_endpoint_full_flow():
    body = {
        "threshold": 10,
        "silence": 5,
        "end": 100,
        "packets": [
            {"id": "p0", "queue": 0, "enqueue_time": 0},
            {"id": "p1", "queue": 0, "enqueue_time": 4},
            {"id": "q0", "queue": 1, "enqueue_time": 2},
            {"id": "p2", "queue": 0, "enqueue_time": 15},
            {"id": "p3", "queue": 0, "enqueue_time": 30},
        ],
        "pauses": [{"queue": 0, "time": 0, "duration": 12}],
    }
    r = client.post("/simulate", json=body)
    assert r.status_code == 200
    data = r.json()
    q0, q1 = data["queues"]
    assert q0["isolation_times"] == [10]
    assert q0["recovery_times"] == [15]
    assert {d["packet_id"] for d in q0["dropped"]} == {"p0", "p1", "p2"}
    assert q0["sent"] == [{"packet_id": "p3", "time": 30}]
    assert q1["sent"] == [{"packet_id": "q0", "time": 2}]
    assert data["summary"] == {"sent": 2, "dropped": 3, "pending": 0}
    assert data["isolations"] == [{"queue": 0, "time": 10}]
    assert data["recoveries"] == [{"queue": 0, "time": 15}]


def test_simulate_validation_error_returns_422():
    r = client.post(
        "/simulate",
        json={
            "threshold": 0,  # 必须 > 0
            "silence": 5,
            "end": 10,
            "packets": [],
            "pauses": [],
        },
    )
    assert r.status_code == 422
