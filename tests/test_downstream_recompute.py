from app import service, store
from app.models import EventIn
from tests.conftest import make_event

TASK = "task-recompute"
MAIN = store.main_branch_id(TASK)


def _seed():
    events = [
        make_event("orch", 1, "TASK_STARTED", "rc:start"),
        make_event("svc-a", 1, "STEP_STARTED", "rc:a-start",
                   payload={"step_id": "a", "step_name": "A"},
                   deps=[{"source_service": "orch", "source_seq": 1}]),
        make_event("svc-a", 2, "STEP_COMPLETED", "rc:a-done",
                   payload={"step_id": "a", "result": 10},
                   deps=[{"source_service": "svc-a", "source_seq": 1}]),
        make_event("svc-b", 1, "STEP_STARTED", "rc:b-start",
                   payload={"step_id": "b", "step_name": "B"},
                   deps=[{"source_service": "svc-a", "source_seq": 2}]),
        make_event("svc-b", 2, "STEP_COMPLETED", "rc:b-done",
                   payload={"step_id": "b", "result": 20},
                   deps=[{"source_service": "svc-b", "source_seq": 1}]),
        make_event("svc-c", 1, "STEP_STARTED", "rc:c-start",
                   payload={"step_id": "c", "step_name": "C"},
                   deps=[{"source_service": "svc-b", "source_seq": 2}]),
        make_event("svc-c", 2, "STEP_COMPLETED", "rc:c-done",
                   payload={"step_id": "c", "result": 30},
                   deps=[{"source_service": "svc-c", "source_seq": 1}]),
        make_event("orch", 2, "TASK_COMPLETED", "rc:done",
                   payload={"result": "all-good"},
                   deps=[{"source_service": "svc-c", "source_seq": 2}]),
    ]
    for e in events:
        service.ingest_event(TASK, MAIN, e)


def _ev(key):
    return next(e for e in store.list_branch_events(MAIN) if e["idempotency_key"] == key)


def test_replace_step_and_auto_replay_downstream():
    _seed()
    a_done = _ev("rc:a-done")

    replacement = EventIn(
        source_service=a_done["source_service"],
        source_seq=a_done["source_seq"],
        event_time=a_done["event_time"],
        event_type="STEP_COMPLETED",
        idempotency_key="ignored",
        causal_deps=a_done["causal_deps"],
        payload={"step_id": "a", "result": 999},
    )
    branch = service.create_branch(TASK, MAIN, a_done["event_id"], replacement, label="a-999")
    branch_id = branch["branch_id"]

    before = service.get_state(branch_id)
    assert next(s for s in before["steps"] if s["step_id"] == "a")["result"] == 999
    assert not any(s["step_id"] == "b" for s in before["steps"])

    replay = service.auto_replay_downstream(branch_id)
    assert len(replay["replayed"]) == 5

    after = replay["state"]
    results = {s["step_id"]: s["result"] for s in after["steps"]}
    assert results == {"a": 999, "b": 20, "c": 30}
    assert after["task_status"] == "COMPLETED"
    assert after["fully_applied"] is True
    assert after["contradictions"] == []


def test_diff_reports_downstream_difference():
    _seed()
    b_done = _ev("rc:b-done")
    replacement = EventIn(
        source_service=b_done["source_service"],
        source_seq=b_done["source_seq"],
        event_time=b_done["event_time"],
        event_type="STEP_FAILED",
        idempotency_key="ignored",
        causal_deps=b_done["causal_deps"],
        payload={"step_id": "b", "error": "boom"},
    )
    branch = service.create_branch(TASK, MAIN, b_done["event_id"], replacement, label="b-fails")
    service.auto_replay_downstream(branch["branch_id"])

    diff = service.diff_branches(MAIN, branch["branch_id"])
    changed_steps = {d["step_id"] for d in diff["step_diffs"]}
    assert "b" in changed_steps
    b_diff = next(d for d in diff["step_diffs"] if d["step_id"] == "b")
    assert b_diff["changes"]["status"]["base"] == "COMPLETED"
    assert b_diff["changes"]["status"]["target"] == "FAILED"
    assert diff["events_only_in_base"] == [b_done["event_id"]]
    assert len(diff["events_only_in_target"]) == 1


def test_replay_blocked_until_dependencies_present():
    _seed()
    a_done = _ev("rc:a-done")
    replacement = EventIn(
        source_service=a_done["source_service"],
        source_seq=a_done["source_seq"],
        event_time=a_done["event_time"],
        event_type="STEP_COMPLETED",
        idempotency_key="ignored",
        causal_deps=a_done["causal_deps"],
        payload={"step_id": "a", "result": 1},
    )
    branch = service.create_branch(TASK, MAIN, a_done["event_id"], replacement, label="a1")
    b_start = _ev("rc:b-start")
    result = service.replay_event(branch["branch_id"], b_start["event_id"])
    assert result["status"] == "REPLAYED"

    c_start = _ev("rc:c-start")
    try:
        service.replay_event(branch["branch_id"], c_start["event_id"])
        assert False, "expected conflict"
    except service.ServiceError as e:
        assert e.status_code == 409


def test_nested_branch_derivation_and_recompute():
    _seed()
    a_done = _ev("rc:a-done")
    r1 = EventIn(
        source_service=a_done["source_service"], source_seq=a_done["source_seq"],
        event_time=a_done["event_time"], event_type="STEP_COMPLETED",
        idempotency_key="ignored", causal_deps=a_done["causal_deps"],
        payload={"step_id": "a", "result": 100},
    )
    b1 = service.create_branch(TASK, MAIN, a_done["event_id"], r1, label="a100")
    service.auto_replay_downstream(b1["branch_id"])

    b_done_b1 = next(e for e in store.list_branch_events(b1["branch_id"]) if e["idempotency_key"] == "rc:b-done")
    r2 = EventIn(
        source_service=b_done_b1["source_service"], source_seq=b_done_b1["source_seq"],
        event_time=b_done_b1["event_time"], event_type="STEP_COMPLETED",
        idempotency_key="ignored", causal_deps=b_done_b1["causal_deps"],
        payload={"step_id": "b", "result": 200},
    )
    b2 = service.create_branch(TASK, b1["branch_id"], b_done_b1["event_id"], r2, label="b200")
    service.auto_replay_downstream(b2["branch_id"])

    state = service.get_state(b2["branch_id"])
    results = {s["step_id"]: s["result"] for s in state["steps"]}
    assert results == {"a": 100, "b": 200, "c": 30}

    b1_state = service.get_state(b1["branch_id"])
    b1_results = {s["step_id"]: s["result"] for s in b1_state["steps"]}
    assert b1_results == {"a": 100, "b": 20, "c": 30}

    main_results = {s["step_id"]: s["result"] for s in service.get_state(MAIN)["steps"]}
    assert main_results == {"a": 10, "b": 20, "c": 30}
