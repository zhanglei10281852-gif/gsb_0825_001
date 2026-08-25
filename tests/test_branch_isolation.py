from app import service, store
from tests.conftest import make_event

TASK = "task-isolation"
MAIN = store.main_branch_id(TASK)


def _seed_main():
    service.ingest_event(TASK, MAIN, make_event("orch", 1, "TASK_STARTED", "i:start"))
    service.ingest_event(TASK, MAIN, make_event("svc-a", 1, "STEP_STARTED", "i:a-start",
        payload={"step_id": "a", "step_name": "A"}, deps=[{"source_service": "orch", "source_seq": 1}]))
    service.ingest_event(TASK, MAIN, make_event("svc-a", 2, "STEP_COMPLETED", "i:a-done",
        payload={"step_id": "a", "result": "original"}, deps=[{"source_service": "svc-a", "source_seq": 1}]))
    service.ingest_event(TASK, MAIN, make_event("svc-b", 1, "STEP_STARTED", "i:b-start",
        payload={"step_id": "b", "step_name": "B"}, deps=[{"source_service": "svc-a", "source_seq": 2}]))
    service.ingest_event(TASK, MAIN, make_event("svc-b", 2, "STEP_COMPLETED", "i:b-done",
        payload={"step_id": "b", "result": "downstream"}, deps=[{"source_service": "svc-b", "source_seq": 1}]))
    service.ingest_event(TASK, MAIN, make_event("orch", 2, "TASK_COMPLETED", "i:done",
        payload={"result": "ok"}, deps=[{"source_service": "svc-b", "source_seq": 2}]))


def _event(key):
    return next(e for e in store.list_branch_events(MAIN) if e["idempotency_key"] == key)


def test_replacement_does_not_pollute_main():
    _seed_main()
    a_done = _event("i:a-done")

    replacement = make_event("svc-a", 2, "STEP_COMPLETED", "ignored",
                             payload={"step_id": "a", "result": "mutated"},
                             deps=[{"source_service": "svc-a", "source_seq": 1}])
    branch = service.create_branch(TASK, MAIN, a_done["event_id"], replacement, label="iso")

    main_state = service.get_state(MAIN)
    branch_state = service.get_state(branch["branch_id"])

    main_a = next(s for s in main_state["steps"] if s["step_id"] == "a")
    branch_a = next(s for s in branch_state["steps"] if s["step_id"] == "a")
    assert main_a["result"] == "original"
    assert branch_a["result"] == "mutated"

    main_events = {e["event_id"] for e in store.list_branch_events(MAIN)}
    branch_events = {e["event_id"] for e in store.list_branch_events(branch["branch_id"])}
    assert a_done["event_id"] in main_events
    assert a_done["event_id"] not in branch_events
    assert branch["replacement_event_id"] in branch_events
    assert branch["replacement_event_id"] not in main_events


def test_events_added_to_branch_not_visible_in_main_or_sibling():
    _seed_main()
    a_done = _event("i:a-done")
    replacement = make_event("svc-a", 2, "STEP_COMPLETED", "ignored",
                             payload={"step_id": "a", "result": "x"},
                             deps=[{"source_service": "svc-a", "source_seq": 1}])
    b1 = service.create_branch(TASK, MAIN, a_done["event_id"], replacement, label="b1")
    b2 = service.create_branch(TASK, MAIN, a_done["event_id"], replacement, label="b2")

    service.ingest_event(TASK, b1["branch_id"], make_event(
        "svc-b", 1, "STEP_STARTED", "i:b1-extra",
        payload={"step_id": "b1extra", "step_name": "extra"},
        deps=[{"source_service": "svc-a", "source_seq": 2}]))

    assert "i:b1-extra" in {e["idempotency_key"] for e in store.list_branch_events(b1["branch_id"])}
    assert "i:b1-extra" not in {e["idempotency_key"] for e in store.list_branch_events(MAIN)}
    assert "i:b1-extra" not in {e["idempotency_key"] for e in store.list_branch_events(b2["branch_id"])}


def test_nested_branch_isolation():
    _seed_main()
    a_done = _event("i:a-done")
    b_start = _event("i:b-start")

    repl1 = make_event("svc-a", 2, "STEP_COMPLETED", "ignored",
                       payload={"step_id": "a", "result": "level1"},
                       deps=[{"source_service": "svc-a", "source_seq": 1}])
    b1 = service.create_branch(TASK, MAIN, a_done["event_id"], repl1, label="level1")
    service.auto_replay_downstream(b1["branch_id"])

    b_start_in_b1 = next(e for e in store.list_branch_events(b1["branch_id"]) if e["idempotency_key"] == "i:b-start")
    repl2 = make_event("svc-b", 1, "STEP_STARTED", "ignored",
                       payload={"step_id": "b", "step_name": "Renamed B"},
                       deps=[{"source_service": "svc-a", "source_seq": 2}])
    b2 = service.create_branch(TASK, b1["branch_id"], b_start_in_b1["event_id"], repl2, label="level2")
    service.auto_replay_downstream(b2["branch_id"])

    main_b = next(s for s in service.get_state(MAIN)["steps"] if s["step_id"] == "b")
    b1_state = service.get_state(b1["branch_id"])
    b2_state = service.get_state(b2["branch_id"])
    b1_b = next(s for s in b1_state["steps"] if s["step_id"] == "b")
    b2_b = next(s for s in b2_state["steps"] if s["step_id"] == "b")

    assert main_b["step_name"] == "B"
    assert b1_b["step_name"] == "B"
    assert b2_b["step_name"] == "Renamed B"

    main_a = next(s for s in service.get_state(MAIN)["steps"] if s["step_id"] == "a")
    b1_a = next(s for s in b1_state["steps"] if s["step_id"] == "a")
    b2_a = next(s for s in b2_state["steps"] if s["step_id"] == "a")
    assert main_a["result"] == "original"
    assert b1_a["result"] == "level1"
    assert b2_a["result"] == "level1"


def test_branch_cannot_replay_replaced_event():
    _seed_main()
    a_done = _event("i:a-done")
    replacement = make_event("svc-a", 2, "STEP_COMPLETED", "ignored",
                             payload={"step_id": "a", "result": "x"},
                             deps=[{"source_service": "svc-a", "source_seq": 1}])
    b1 = service.create_branch(TASK, MAIN, a_done["event_id"], replacement, label="b1")
    try:
        service.replay_event(b1["branch_id"], a_done["event_id"])
        assert False, "expected ServiceError"
    except service.ServiceError as e:
        assert e.status_code == 409
