# Distributed Task Event Replay Service

A local, self-contained backend that accepts **concurrent, out-of-order, duplicated, and
delayed** task execution events from many business services, stores them as an **immutable
event log**, and continuously reconstructs an **explainable task state** (timeline, blocking
reasons, contradictions). It also supports **hypothetical replay branches**: fork history at
any step, replace that step's result, recompute downstream state, diff branches, and derive
branches from branches — all without polluting the original record or other branches.

No external services are required: storage is a local SQLite file (WAL mode), the API is
FastAPI, and everything runs with `python run.py`.

---

## Why it is built this way

Business services report events that may arrive in any order, may be duplicated (retries),
may be delayed, and may temporarily reference events that have not arrived yet. Instead of
mutating "current state", the service:

1. **Appends immutable raw events** to a log. An event is never updated or deleted.
2. **Rebuilds state from the log** on every change by constructing a causal DAG and applying
   events in a deterministic topological order.
3. When a missing predecessor finally arrives, the state is **re-derived from scratch**, so
   the result converges correctly — there is no historical overwrite to "fix" things.

Branches are isolated views over the same immutable events. A branch inherits the events
that precede the fork, excludes the replaced event and its downstream causal descendants,
adds one synthetic replacement event, and can then re-admit ("replay") downstream events
whose dependencies are now satisfied. Deriving a branch from a branch works the same way.

---

## Event model

Each event reported to `POST /api/tasks/{task_id}/events` contains:

| Field | Meaning |
|---|---|
| `source_service` | Name of the service that produced the event |
| `source_seq` | Monotonic sequence number **per source service** (defines per-source order) |
| `event_time` | ISO-8601 time when the event happened (not when it was delivered) |
| `event_type` | One of `TASK_STARTED`, `STEP_STARTED`, `STEP_COMPLETED`, `STEP_FAILED`, `TASK_COMPLETED`, `TASK_FAILED` |
| `idempotency_key` | Caller-chosen key; submitting the same key twice is a no-op and returns the original event |
| `causal_deps` | List of `{source_service, source_seq}` the event causally depends on |
| `payload` | Event-specific data (e.g. `step_id`, `result`, `error`) |

### Ordering rules

- An edge `dep -> event` is created for every resolved causal dependency.
- Implicit edges order consecutive events from the **same source service** by `source_seq`.
- Gaps do **not** block; when the missing event arrives later it is inserted into the order
  on the next reconstruction.
- Events whose explicit deps cannot be resolved are reported as **blocked** with the exact
  missing dependencies.
- A dependency cycle is reported as a **contradiction**.

### Contradictions detected

- `DUPLICATE_SOURCE_SEQ` — two different events (different idempotency keys) claim the same
  `(source_service, source_seq)`.
- `CAUSAL_CYCLE` — dependencies form a cycle.
- State-machine violations: `EVENT_BEFORE_START`, `TASK_ALREADY_STARTED`,
  `STEP_ALREADY_STARTED`, `COMPLETING_NON_RUNNING_STEP`, `FAILING_NON_RUNNING_STEP`,
  `TASK_NOT_RUNNING`, `TASK_COMPLETED_WITH_RUNNING_STEPS`, `TASK_ALREADY_TERMINAL`,
  `EVENT_AFTER_TERMINAL`, `UNKNOWN_EVENT_TYPE`, `MISSING_STEP_ID`.

Raw events are **kept** even when contradictory; contradictions are surfaced in the
reconstructed state rather than causing rejection.

---

## Project layout

```
.
├── app/
│   ├── config.py          # Configuration (DB path, main-branch label)
│   ├── db.py              # SQLite connection, schema, transactions
│   ├── models.py          # Pydantic request/response models
│   ├── store.py           # Persistence: events, branches, membership, idempotency
│   ├── reconstruct.py     # DAG build, topological sort, state machine, diff
│   ├── service.py         # Business logic: ingest, fork, replay, diff
│   └── main.py            # FastAPI routes
├── sample_data/
│   └── task_order_processing.json   # 10 events deliberately shuffled
├── tests/                 # 19 automated tests (pytest)
├── seed.py                # Load sample data, show convergence
├── replay_demo.py         # Fork + replace + recompute + diff + nested branch
├── run.py                 # uvicorn entrypoint
└── requirements.txt
```

The SQLite database lives at `data/event_replay.db` by default. Override the location with
the `EVENT_REPLAY_DB` environment variable.

---

## Running locally

Requires Python 3.11+.

```powershell
# 1. Install dependencies
pip install -r requirements.txt

# 2. (optional) load the shuffled sample data and watch it converge
python seed.py --reset

# 3. start the API
python run.py
```

The API starts on `http://127.0.0.1:8000`. Interactive OpenAPI docs are at
`http://127.0.0.1:8000/docs`.

To see the hypothetical-replay workflow (fork, replace a result, recompute downstream,
diff, nested branch) against the seeded data:

```powershell
python replay_demo.py
```

---

## API reference

### Health
- `GET /health`

### Tasks and events
- `GET  /api/tasks` — list task ids that have events.
- `POST /api/tasks/{task_id}/events` — report an event (idempotent).
- `GET  /api/tasks/{task_id}/events` — raw immutable event log for the task.
- `GET  /api/tasks/{task_id}/state?branch_id=main` — reconstructed state.
- `GET  /api/tasks/{task_id}/timeline?branch_id=main` — ordered timeline, blocked events, contradictions.

### Branches
- `GET  /api/tasks/{task_id}/branches` — list branches for a task.
- `POST /api/tasks/{task_id}/branches` — create a replay branch.
- `GET  /api/branches/{branch_id}` — branch metadata.
- `GET  /api/branches/{branch_id}/events` — events in this branch.
- `GET  /api/branches/{branch_id}/state` — reconstructed state of the branch.
- `GET  /api/branches/{branch_id}/timeline` — timeline of the branch.
- `POST /api/branches/{branch_id}/events` — append a new event to a branch.
- `POST /api/branches/{branch_id}/replay` — body `{"event_id": "..."}`; re-admit a parent
  event whose deps are now satisfied.
- `POST /api/branches/{branch_id}/auto-replay` — repeatedly re-admit all eligible parent
  events (downstream recomputation).
- `GET  /api/branches/{branch_id}/diff?other_branch_id={base}` — compare `other_branch_id`
  (base) against this branch (target). `other_branch_id` accepts the caller-facing alias
  `main` (resolved to the task's internal `main:{task_id}`) as well as a concrete branch id.

### Creating a branch

```json
POST /api/tasks/order-42/branches
{
  "parent_branch_id": "main",
  "replaced_event_id": "evt_...",
  "label": "charge-failed",
  "replacement": {
    "source_service": "svc-payment",
    "source_seq": 2,
    "event_time": "2026-08-25T10:06:00Z",
    "event_type": "STEP_FAILED",
    "idempotency_key": "any-string",
    "causal_deps": [{"source_service": "svc-payment", "source_seq": 1}],
    "payload": {"step_id": "charge", "error": {"code": "CARD_DECLINED"}}
  }
}
```

The replacement inherits the causal position of `replaced_event_id` (same
`source_service`/`source_seq`), so downstream events that depended on that position resolve
to the replacement instead. The replaced event is excluded from the branch and cannot be
replayed back into it.

---

## Sample data

`sample_data/task_order_processing.json` models an order pipeline
(`validate -> reserve -> charge -> ship -> task completed`) across five services. The events
are stored in a **deliberately shuffled delivery order**:

- `reserve` start arrives before `validate` completes -> it is **blocked**.
- `charge` start arrives before `reserve` completes -> it is also **blocked**.
- When the late predecessors arrive, the blocked events unblock and the timeline converges
  to the correct causal order.

`seed.py` prints the blocked/applied counts after each delivery so you can see convergence.

---

## Concurrency, idempotency, and crash safety

- **Idempotency** is enforced by a `(branch_id, idempotency_key)` unique constraint. A
  duplicate request returns the original event; no second row is written.
- **Concurrent writes** are serialized by a process-wide write lock, and SQLite runs in
  `WAL` mode with `BEGIN IMMEDIATE` transactions. Reads are lock-free and see a consistent
  committed snapshot.
- **Atomicity**: every event insert (event row + branch membership + deps + idempotency
  row) is one transaction. A crash mid-transaction rolls back completely — no partial
  state, no duplicate branches.
- **Durability / restart**: state is **derived**, not stored. On restart the service simply
  rebuilds state from the immutable event log, so there is nothing to repair. Branches are
  persisted as membership rows and are reconstructed identically after restart.

---

## Tests

```powershell
python -m pytest tests/ -v
```

The suite contains 19 tests across five files:

| File | What it covers |
|---|---|
| `tests/test_unordered_completion.py` | Out-of-order delivery, blocking on missing deps, late-predecessor convergence without history overwrite, duplicate-seq and invalid-transition contradictions |
| `tests/test_concurrent_idempotency.py` | 40 concurrent submissions of the same idempotency key store exactly one event; 15 concurrent distinct events all persist; HTTP idempotency |
| `tests/test_state_recovery.py` | State and branch recovery in a fresh subprocess (simulated restart), idempotency surviving restart, transaction rollback on failure |
| `tests/test_branch_isolation.py` | Replacement does not leak into main/siblings, events added to a branch stay there, nested-branch isolation, replaced event cannot be replayed |
| `tests/test_downstream_recompute.py` | Fork + replace + auto-replay downstream, step/result/task diff, replay blocked until deps exist, nested derivation and recompute |

The recovery tests launch a separate Python interpreter pointed at the same database file,
verifying behavior across a true process restart rather than only in-process.
