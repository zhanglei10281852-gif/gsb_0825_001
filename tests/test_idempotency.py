"""场景 2：并发上报与重复请求的幂等性。"""
from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

from fastapi.testclient import TestClient

from .conftest import make_event, post


def test_concurrent_duplicate_reports_store_once(client: TestClient):
    event = make_event("dup-1", "TASK_STARTED", task="T-DUP", svc="orch", seq=1)

    results: list[dict] = []
    errors: list[Exception] = []

    def worker() -> None:
        try:
            # 每个线程使用独立的 TestClient，但共享同一个 app / 数据库
            local = TestClient(client.app)
            resp = local.post("/api/events", json=event)
            assert resp.status_code == 200, resp.text
            results.append(resp.json()["result"])
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=16) as pool:
        futures = [pool.submit(worker) for _ in range(32)]
        for f in as_completed(futures):
            f.result()

    assert not errors, errors
    assert len(results) == 32
    assert sum(1 for r in results if r["status"] == "accepted") == 1
    assert sum(1 for r in results if r["status"] == "deduped") == 31

    # 原始日志中只有一条，状态也只有一份
    resp = client.get("/api/tasks/T-DUP/events")
    assert resp.json()["total"] == 1
    state = client.get("/api/tasks/T-DUP").json()
    assert state["event_count"] == 1
    assert state["status"] == "RUNNING"


def test_batch_with_duplicates_and_overlap(client: TestClient):
    e1 = make_event("b1", "TASK_STARTED", task="T-B", svc="orch", seq=1)
    e2 = make_event("b2", "STEP_STARTED", task="T-B", svc="w", seq=1, step="s", deps=["b1"])

    r1 = client.post("/api/events/batch", json=[e1, e2, e1]).json()
    statuses = [r["status"] for r in r1["results"]]
    assert statuses == ["accepted", "accepted", "deduped"]

    # 与上一批重叠的再次并发提交
    barrier = threading.Barrier(4)

    def batch_worker() -> list[str]:
        barrier.wait()
        local = TestClient(client.app)
        resp = local.post("/api/events/batch", json=[e1, e2])
        assert resp.status_code == 200
        return [x["status"] for x in resp.json()["results"]]

    with ThreadPoolExecutor(max_workers=4) as pool:
        outs = list(pool.map(lambda _: batch_worker(), range(4)))
    for out in outs:
        assert out == ["deduped", "deduped"]

    resp = client.get("/api/tasks/T-B/events")
    assert resp.json()["total"] == 2


def test_same_key_different_content_is_conflict_and_keeps_original(client: TestClient):
    e1 = make_event("k1", "STEP_SUCCEEDED", task="T-K", svc="w", seq=1,
                    step="s", payload={"result": {"v": 1}})
    post(client, e1)

    e2 = dict(e1)
    e2["payload"] = {"result": {"v": 2}}  # 同幂等键但内容不同
    resp = client.post("/api/events", json=e2).json()
    assert resp["result"]["status"] == "conflict"

    events = client.get("/api/tasks/T-K/events").json()["events"]
    assert len(events) == 1
    assert events[0]["payload"] == {"result": {"v": 1}}  # 先到的原始记录不可变
