import argparse
import json
import pathlib

from app import config, service, store
from app.db import init_db
from app.models import EventIn

BASE = pathlib.Path(__file__).resolve().parent
SAMPLE = BASE / "sample_data" / "task_order_processing.json"
TASK_ID = "order-42"
MAIN_BRANCH = store.main_branch_id(TASK_ID)


def reset_db():
    db = pathlib.Path(config.DB_PATH)
    if db.exists():
        db.unlink()
    for suffix in ("-wal", "-shm"):
        p = pathlib.Path(str(db) + suffix)
        if p.exists():
            p.unlink()
    init_db()


def main():
    parser = argparse.ArgumentParser(description="Seed the event replay service with sample data.")
    parser.add_argument("--reset", action="store_true", help="Delete the database before seeding")
    args = parser.parse_args()

    if args.reset:
        reset_db()
    else:
        init_db()

    events = [EventIn(**e) for e in json.loads(SAMPLE.read_text(encoding="utf-8"))]
    print(f"Seeding task {TASK_ID} with {len(events)} events delivered out of order...\n")

    for i, event in enumerate(events, 1):
        result = service.ingest_event(TASK_ID, MAIN_BRANCH, event)
        state = result["state"]
        blocked = len(state["blocked"])
        contradictions = len(state["contradictions"])
        print(
            f"  [{i:2d}] {event.event_type:20s} from {event.source_service:18s} seq {event.source_seq} "
            f"-> {result['status']:9s} | applied={state['stats']['applied']} "
            f"blocked={blocked} contradictions={contradictions}"
        )

    state = service.get_state(MAIN_BRANCH)
    print("\n=== Final reconstructed task state ===")
    print(f"task_status : {state['task_status']}")
    print(f"fully_applied: {state['fully_applied']}")
    print("steps:")
    for step in state["steps"]:
        print(f"  - {step['step_id']:10s} {step['status']:10s} result={step['result']}")
    print("\ntimeline (causal order):")
    for entry in state["timeline"]:
        print(f"  {entry['order']:2d}. {entry['event_type']:20s} {entry['summary']}")

    if state["blocked"]:
        print("\nblocked events:")
        for b in state["blocked"]:
            print(f"  - {b['event_type']} missing {b['missing_deps']}")
    if state["contradictions"]:
        print("\ncontradictions:")
        for c in state["contradictions"]:
            print(f"  - [{c['code']}] {c['message']}")

    print(f"\nDatabase: {config.DB_PATH}")
    print("Run the API with: python run.py")


if __name__ == "__main__":
    main()
