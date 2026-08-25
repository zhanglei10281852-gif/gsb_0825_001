from concurrent.futures import ThreadPoolExecutor

from app import service, store
from tests.conftest import make_event

TASK = "task-concurrent"
MAIN = store.main_branch_id(TASK)


def test_concurrent_duplicate_idempotency_keys_store_once():
    start = make_event("orch", 1, "TASK_STARTED", "c:start")
    service.ingest_event(TASK, MAIN, start)

    event = make_event(
        "svc-x", 1, "STEP_STARTED", "c:same-key",
        payload={"step_id": "s1"},
        deps=[{"source_service": "orch", "source_seq": 1}],
    )

    def submit(_):
        return service.ingest_event(TASK, MAIN, event.model_copy(deep=True))

    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(submit, range(40)))

    accepted = [r for r in results if r["status"] == "ACCEPTED"]
    duplicates = [r for r in results if r["status"] == "DUPLICATE"]
    assert len(accepted) == 1
    assert len(duplicates) == 39

    event_ids = {r["event_id"] for r in results}
    assert len(event_ids) == 1

    events = store.list_branch_events(MAIN)
    step_events = [e for e in events if e["idempotency_key"] == "c:same-key"]
    assert len(step_events) == 1

    state = service.get_state(MAIN)
    assert len(state["contradictions"]) == 0
    assert state["stats"]["total_events"] == 2


def test_concurrent_distinct_events_all_persisted():
    service.ingest_event(
        TASK, MAIN,
        make_event("orch", 1, "TASK_STARTED", "d:start"),
    )

    def submit(i):
        ev = make_event(
            "svc-x", i, "STEP_STARTED", f"d:key-{i}",
            payload={"step_id": f"s{i}"},
            deps=[{"source_service": "orch", "source_seq": 1}],
            event_time=f"2026-01-01T00:00:{i:02d}Z",
        )
        return service.ingest_event(TASK, MAIN, ev)

    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(submit, range(1, 16)))

    assert all(r["status"] == "ACCEPTED" for r in results)
    events = store.list_branch_events(MAIN)
    assert len(events) == 16
    state = service.get_state(MAIN)
    assert state["stats"]["total_events"] == 16
    assert len(state["blocked"]) == 0


def test_http_post_idempotent(client):
    payload = {
        "source_service": "orch",
        "source_seq": 1,
        "event_time": "2026-01-01T00:00:00Z",
        "event_type": "TASK_STARTED",
        "idempotency_key": "http:start",
        "causal_deps": [],
        "payload": {},
    }
    r1 = client.post("/api/tasks/http-task/events", json=payload)
    r2 = client.post("/api/tasks/http-task/events", json=payload)
    assert r1.status_code == 200 and r2.status_code == 200
    assert r1.json()["status"] == "ACCEPTED"
    assert r2.json()["status"] == "DUPLICATE"
    assert r1.json()["event_id"] == r2.json()["event_id"]
