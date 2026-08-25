"""Seed a demo database with realistic, messy example data.

Scenario: task "order-001" reported by three services. Events arrive
out of order, one event is blocked on a missing prerequisite (which arrives
late), one duplicate is re-reported, and one contradictory pair exists.

Usage:
    python -m app.seed [db_path]      # default: demo.db
Then start the API against the same file:
    set REPLAY_DB=demo.db && uvicorn app.main:app --port 8000
"""

from __future__ import annotations

import sys

from .store import Store

T = "2026-08-25T10:0{}:00Z"

DEMO_EVENTS = [
    # --- arrives BEFORE its prerequisite exists (blocked at first) ---
    {
        "task_id": "order-001",
        "source_service": "notify-svc",
        "source_seq": 1,
        "event_time": T.format(4),
        "event_type": "STEP_COMPLETED",
        "step_id": "notify",
        "payload": {"output": {"notified": True, "channel": "email"}},
        "idempotency_key": "order-001:notify:completed",
        "causal_deps": ["order-001:charge:completed"],
    },
    # --- normal events, deliberately shuffled ---
    {
        "task_id": "order-001",
        "source_service": "payment-svc",
        "source_seq": 1,
        "event_time": T.format(3),
        "event_type": "STEP_STARTED",
        "step_id": "charge",
        "payload": {},
        "idempotency_key": "order-001:charge:started",
        "causal_deps": ["order-001:validate:completed"],
    },
    {
        "task_id": "order-001",
        "source_service": "order-svc",
        "source_seq": 1,
        "event_time": T.format(0),
        "event_type": "TASK_CREATED",
        "step_id": None,
        "payload": {"customer": "c-42", "amount": 199.0},
        "idempotency_key": "order-001:created",
        "causal_deps": [],
    },
    {
        "task_id": "order-001",
        "source_service": "order-svc",
        "source_seq": 3,
        "event_time": T.format(2),
        "event_type": "STEP_COMPLETED",
        "step_id": "validate",
        "payload": {"output": {"valid": True, "items": 3}},
        "idempotency_key": "order-001:validate:completed",
        "causal_deps": ["order-001:validate:started"],
    },
    {
        "task_id": "order-001",
        "source_service": "order-svc",
        "source_seq": 2,
        "event_time": T.format(1),
        "event_type": "STEP_STARTED",
        "step_id": "validate",
        "payload": {},
        "idempotency_key": "order-001:validate:started",
        "causal_deps": ["order-001:created"],
    },
    # --- a duplicate re-report of the same event (idempotent no-op) ---
    {
        "task_id": "order-001",
        "source_service": "order-svc",
        "source_seq": 3,
        "event_time": T.format(2),
        "event_type": "STEP_COMPLETED",
        "step_id": "validate",
        "payload": {"output": {"valid": True, "items": 3}},
        "idempotency_key": "order-001:validate:completed",
        "causal_deps": ["order-001:validate:started"],
    },
    # --- contradictory pair: same source+seq, different content ---
    {
        "task_id": "order-001",
        "source_service": "payment-svc",
        "source_seq": 2,
        "event_time": T.format(5),
        "event_type": "STEP_COMPLETED",
        "step_id": "charge",
        "payload": {"output": {"charged": 199.0, "currency": "CNY"}},
        "idempotency_key": "order-001:charge:completed",
        "causal_deps": ["order-001:charge:started"],
    },
    {
        "task_id": "order-001",
        "source_service": "payment-svc",
        "source_seq": 2,
        "event_time": T.format(5),
        "event_type": "STEP_COMPLETED",
        "step_id": "charge",
        "payload": {"output": {"charged": 999.0, "currency": "CNY"}},
        "idempotency_key": "order-001:charge:completed-v2",
        "causal_deps": ["order-001:charge:started"],
    },
]

# The late prerequisite that makes everything converge. Not seeded: POST it
# to the running service to watch the blocked "notify" event resolve:
LATE_EVENT = {
    "task_id": "order-001",
    "source_service": "payment-svc",
    "source_seq": 3,
    "event_time": T.format(6),
    "event_type": "TASK_COMPLETED",
    "step_id": None,
    "payload": {},
    "idempotency_key": "order-001:task:completed",
    "causal_deps": ["order-001:notify:completed"],
}


def main() -> None:
    path = sys.argv[1] if len(sys.argv) > 1 else "demo.db"
    store = Store(path)
    result = store.ingest(DEMO_EVENTS)
    print(f"Seeded {path}: accepted={len(result['accepted'])} duplicates={result['duplicates']}")
    print()
    print("Start the API against this database:")
    print("  set REPLAY_DB=demo.db && uvicorn app.main:app --port 8000   (Windows cmd)")
    print("  $env:REPLAY_DB='demo.db'; uvicorn app.main:app --port 8000   (PowerShell)")
    print()
    print("Then try:")
    print("  curl http://127.0.0.1:8000/tasks/order-001/state")
    print("  curl http://127.0.0.1:8000/tasks/order-001/timeline")
    print("  curl http://127.0.0.1:8000/tasks/order-001/blocked")
    print("  curl http://127.0.0.1:8000/tasks/order-001/conflicts")
    print()
    print("The 'notify' step is initially BLOCKED because 'order-001:charge:completed'")
    print("arrived later than the notify event. It converges automatically.")
    print("Finally, close the task by POSTing the late terminal event:")
    print('  curl -X POST http://127.0.0.1:8000/events -H "Content-Type: application/json"')
    print(f'       -d "{{\\"events\\": [{_inline(LATE_EVENT)}]}}"')


def _inline(e: dict) -> str:
    import json

    return json.dumps(e).replace('"', '\\"')


if __name__ == "__main__":
    main()
