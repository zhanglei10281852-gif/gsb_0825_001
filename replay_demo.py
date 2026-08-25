import argparse
import json
import pathlib

from app import config
from app.db import init_db
from app.models import EventIn
from app import service, store

BASE = pathlib.Path(__file__).resolve().parent
SAMPLE = BASE / "sample_data" / "task_order_processing.json"
TASK_ID = "order-42"
MAIN_BRANCH = store.main_branch_id(TASK_ID)


def reset_and_seed():
    db = pathlib.Path(config.DB_PATH)
    if db.exists():
        db.unlink()
    for suffix in ("-wal", "-shm"):
        p = pathlib.Path(str(db) + suffix)
        if p.exists():
            p.unlink()
    init_db()
    events = [EventIn(**e) for e in json.loads(SAMPLE.read_text(encoding="utf-8"))]
    for event in events:
        service.ingest_event(TASK_ID, MAIN_BRANCH, event)


def find_event(idempotency_key: str):
    for ev in store.list_branch_events(MAIN_BRANCH):
        if ev["idempotency_key"] == idempotency_key:
            return ev
    raise RuntimeError(f"event {idempotency_key} not found")


def banner(title):
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


def main():
    parser = argparse.ArgumentParser(description="Demonstrate hypothetical replay branches.")
    parser.add_argument("--reset", action="store_true", default=True)
    args = parser.parse_args()
    if args.reset:
        reset_and_seed()
    else:
        init_db()

    main_state = service.get_state(MAIN_BRANCH)
    banner("Original execution (main branch)")
    for s in main_state["steps"]:
        print(f"  {s['step_id']:10s} {s['status']:10s} result={s['result']}")
    print(f"  task: {main_state['task_status']}  result={main_state['task_result']}")

    charge_complete = find_event("order-42:charge-complete")

    failed_replacement = EventIn(
        source_service=charge_complete["source_service"],
        source_seq=charge_complete["source_seq"],
        event_time="2026-08-25T10:06:00Z",
        event_type="STEP_FAILED",
        idempotency_key="will-be-replaced",
        causal_deps=charge_complete["causal_deps"],
        payload={"step_id": "charge", "error": {"code": "CARD_DECLINED", "message": "Insufficient funds"}},
    )

    banner("Create replay branch: charge payment FAILS instead of succeeding")
    branch = service.create_branch(
        task_id=TASK_ID,
        parent_branch_id=MAIN_BRANCH,
        replaced_event_id=charge_complete["event_id"],
        replacement=failed_replacement,
        label="charge-failed",
    )
    branch_id = branch["branch_id"]
    print(f"  branch_id: {branch_id}")
    print(f"  excluded downstream events: {len(branch['excluded_event_ids'])}")
    state = service.get_state(branch_id)
    print("  state before downstream replay:")
    for s in state["steps"]:
        print(f"    {s['step_id']:10s} {s['status']:10s} result={s['result']} error={s['error']}")
    print(f"    task: {state['task_status']}  blocked={len(state['blocked'])}")

    banner("Auto-replay downstream events onto the branch (recompute)")
    replay = service.auto_replay_downstream(branch_id)
    print(f"  replayed {len(replay['replayed'])} event(s): {replay['replayed']}")
    state = replay["state"]
    for s in state["steps"]:
        print(f"    {s['step_id']:10s} {s['status']:10s} result={s['result']} error={s['error']}")
    print(f"    task: {state['task_status']}  contradictions={len(state['contradictions'])}")

    banner("Diff: original (base) vs replay branch (target)")
    diff = service.diff_branches(MAIN_BRANCH, branch_id)
    print(f"  summary: {diff['summary']}")
    print(f"  task status: {diff['base_task_status']} -> {diff['target_task_status']}")
    for d in diff["step_diffs"]:
        print(f"  step {d['step_id']} changed:")
        for field, change in d["changes"].items():
            print(f"    {field}: {change['base']}  ->  {change['target']}")
    print(f"  events only in original: {len(diff['events_only_in_base'])}")
    print(f"  events only in branch  : {len(diff['events_only_in_target'])}")

    banner("Derive a second-level branch from the replay branch")
    ship_start = None
    for ev in store.list_branch_events(MAIN_BRANCH):
        if ev["idempotency_key"] == "order-42:ship-start":
            ship_start = ev
            break
    expedited = EventIn(
        source_service=ship_start["source_service"],
        source_seq=ship_start["source_seq"],
        event_time="2026-08-25T10:07:00Z",
        event_type="STEP_STARTED",
        idempotency_key="will-be-replaced",
        causal_deps=ship_start["causal_deps"],
        payload={"step_id": "ship", "step_name": "Expedited shipping"},
    )
    branch2 = service.create_branch(
        task_id=TASK_ID,
        parent_branch_id=branch_id,
        replaced_event_id=ship_start["event_id"],
        replacement=expedited,
        label="charge-failed-expedited",
    )
    service.auto_replay_downstream(branch2["branch_id"])
    state2 = service.get_state(branch2["branch_id"])
    print(f"  nested branch: {branch2['branch_id']}")
    ship = next(s for s in state2["steps"] if s["step_id"] == "ship")
    print(f"  ship step_name after nested replacement: {ship['step_name']}")
    print("  (main branch remains untouched)")
    untouched = service.get_state(MAIN_BRANCH)
    main_ship = next(s for s in untouched["steps"] if s["step_id"] == "ship")
    print(f"  main ship step_name: {main_ship['step_name']}")

    banner("Done")
    print(f"Database: {config.DB_PATH}")
    print("Explore with the API:  python run.py  then open http://127.0.0.1:8000/docs")


if __name__ == "__main__":
    main()
