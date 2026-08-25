from app import service, store
from tests.conftest import make_event

TASK = "task-unordered"
MAIN = store.main_branch_id(TASK)


def _ingest(event):
    return service.ingest_event(TASK, MAIN, event)


def test_out_of_order_events_block_until_deps_arrive():
    a = make_event("orch", 1, "TASK_STARTED", "u:start", event_time="2026-01-01T00:00:00Z")
    b = make_event("svc-a", 1, "STEP_STARTED", "u:a-start",
                   payload={"step_id": "a", "step_name": "A"},
                   deps=[{"source_service": "orch", "source_seq": 1}],
                   event_time="2026-01-01T00:01:00Z")
    c = make_event("svc-a", 2, "STEP_COMPLETED", "u:a-done",
                   payload={"step_id": "a", "result": 1},
                   deps=[{"source_service": "svc-a", "source_seq": 1}],
                   event_time="2026-01-01T00:02:00Z")
    d = make_event("svc-b", 1, "STEP_STARTED", "u:b-start",
                   payload={"step_id": "b", "step_name": "B"},
                   deps=[{"source_service": "svc-a", "source_seq": 2}],
                   event_time="2026-01-01T00:03:00Z")
    e = make_event("svc-b", 2, "STEP_COMPLETED", "u:b-done",
                   payload={"step_id": "b", "result": 2},
                   deps=[{"source_service": "svc-b", "source_seq": 1}],
                   event_time="2026-01-01T00:04:00Z")
    finish = make_event("orch", 2, "TASK_COMPLETED", "u:done",
                        payload={"result": "ok"},
                        deps=[{"source_service": "svc-b", "source_seq": 2}],
                        event_time="2026-01-01T00:05:00Z")

    _ingest(a)
    _ingest(b)

    res_d = _ingest(d)
    assert len(res_d["state"]["blocked"]) == 1
    assert res_d["state"]["blocked"][0]["event_type"] == "STEP_STARTED"
    assert res_d["state"]["blocked"][0]["missing_deps"] == [
        {"source_service": "svc-a", "source_seq": 2}
    ]

    res_c = _ingest(c)
    assert len(res_c["state"]["blocked"]) == 0
    timeline_types = [t["event_type"] for t in res_c["state"]["timeline"]]
    assert timeline_types == ["TASK_STARTED", "STEP_STARTED", "STEP_COMPLETED", "STEP_STARTED"]

    _ingest(e)
    final = _ingest(finish)["state"]
    assert final["task_status"] == "COMPLETED"
    assert final["fully_applied"] is True
    assert [t["event_type"] for t in final["timeline"]] == [
        "TASK_STARTED",
        "STEP_STARTED",
        "STEP_COMPLETED",
        "STEP_STARTED",
        "STEP_COMPLETED",
        "TASK_COMPLETED",
    ]
    assert [t["source_service"] for t in final["timeline"]] == [
        "orch", "svc-a", "svc-a", "svc-b", "svc-b", "orch"
    ]


def test_late_predecessor_converges_without_overwriting_history():
    a = make_event("orch", 1, "TASK_STARTED", "late:start", event_time="2026-01-01T00:00:00Z")
    b_start = make_event("svc-a", 1, "STEP_STARTED", "late:a-start",
                         payload={"step_id": "a"}, deps=[{"source_service": "orch", "source_seq": 1}])
    b_done = make_event("svc-a", 2, "STEP_COMPLETED", "late:a-done",
                        payload={"step_id": "a", "result": "first"},
                        deps=[{"source_service": "svc-a", "source_seq": 1}])
    c_start = make_event("svc-c", 1, "STEP_STARTED", "late:c-start",
                         payload={"step_id": "c"},
                         deps=[{"source_service": "svc-a", "source_seq": 2}])

    _ingest(a)
    _ingest(b_start)
    blocked = _ingest(c_start)["state"]
    assert len(blocked["blocked"]) == 1

    before_events = len(service.get_state(MAIN)["timeline"])
    _ingest(b_done)
    after = service.get_state(MAIN)

    assert after["fully_applied"] is True
    assert len(after["timeline"]) == before_events + 2
    a_step = next(s for s in after["steps"] if s["step_id"] == "a")
    assert a_step["result"] == "first"
    c_step = next(s for s in after["steps"] if s["step_id"] == "c")
    assert c_step["status"] == "RUNNING"
    assert after["contradictions"] == []


def test_duplicate_source_seq_is_flagged_as_contradiction():
    _ingest(make_event("orch", 1, "TASK_STARTED", "dup:start"))
    _ingest(make_event("svc-x", 1, "STEP_STARTED", "dup:s1",
                       payload={"step_id": "s1"},
                       deps=[{"source_service": "orch", "source_seq": 1}]))
    _ingest(make_event("svc-x", 1, "STEP_STARTED", "dup:s1-conflict",
                       payload={"step_id": "s1"},
                       deps=[{"source_service": "orch", "source_seq": 1}]))
    state = service.get_state(MAIN)
    codes = {c["code"] for c in state["contradictions"]}
    assert "DUPLICATE_SOURCE_SEQ" in codes


def test_completing_never_started_step_is_contradiction():
    _ingest(make_event("orch", 1, "TASK_STARTED", "bad:start"))
    _ingest(make_event("svc-x", 1, "STEP_COMPLETED", "bad:ghost",
                       payload={"step_id": "ghost", "result": 1}))
    state = service.get_state(MAIN)
    codes = {c["code"] for c in state["contradictions"]}
    assert "COMPLETING_NON_RUNNING_STEP" in codes
