"""Deterministic state reconstruction from raw events.

Pure functions, no I/O. The same event set always reduces to the same state,
regardless of arrival order. History is never mutated: late prerequisite
events simply unblock pending events on the next reduction, so the task
converges to a consistent result by re-derivation, not by overwriting data.

Reduction rules (deterministic, documented):
1. Conflict pre-pass: if two events share (source_service, source_seq) but
   have different content, the one with the lexicographically smallest
   idempotency key wins; losers are excluded and reported as conflicts.
2. An event is applicable only when every causal dependency (by idempotency
   key) is present in the set and already applied. Applicable events are
   applied in order (event_time, source_service, source_seq, idempotency_key).
3. Events left unapplied after a fixpoint is reached are "blocked":
   - missing_dependency: some dependency has never been reported;
   - dependency_blocked: dependencies exist but are themselves blocked.
4. If multiple applied STEP_COMPLETED events target the same step with
   different outputs, the later one in deterministic order wins and a
   step_result_conflict is reported.
"""

from __future__ import annotations

import json

TERMINAL_STEP_EVENTS = ("STEP_COMPLETED", "STEP_FAILED")

_CONTENT_FIELDS = (
    "task_id",
    "source_service",
    "source_seq",
    "event_time",
    "event_type",
    "step_id",
    "payload",
    "causal_deps",
)


def canonical(e: dict) -> str:
    return json.dumps({k: e.get(k) for k in _CONTENT_FIELDS}, sort_keys=True, default=str)


def order_key(e: dict) -> tuple:
    return (e["event_time"], e["source_service"], e["source_seq"], e["idempotency_key"])


def _apply(state: dict, e: dict) -> None:
    t = e["event_type"]
    sid = e.get("step_id")
    steps = state["steps"]
    if t == "TASK_CREATED":
        state["status"] = "CREATED"
    elif t == "STEP_STARTED" and sid:
        steps.setdefault(sid, {"status": None, "output": None, "error": None})["status"] = "RUNNING"
        if state["status"] in (None, "CREATED"):
            state["status"] = "RUNNING"
    elif t == "STEP_COMPLETED" and sid:
        st = steps.setdefault(sid, {"status": None, "output": None, "error": None})
        st["status"] = "COMPLETED"
        st["output"] = e["payload"].get("output")
        st["updated_by"] = e["idempotency_key"]
    elif t == "STEP_FAILED" and sid:
        st = steps.setdefault(sid, {"status": None, "output": None, "error": None})
        st["status"] = "FAILED"
        st["error"] = e["payload"].get("error")
        st["updated_by"] = e["idempotency_key"]
    elif t == "TASK_COMPLETED":
        state["status"] = "COMPLETED"
    elif t == "TASK_FAILED":
        state["status"] = "FAILED"


def reduce_events(events: list[dict]) -> dict:
    """Reduce an event set into {state, timeline, blocked, conflicts}."""
    conflicts: list[dict] = []

    # 1. source-sequence contradiction pre-pass
    losers: set[str] = set()
    groups: dict[tuple, list[dict]] = {}
    for e in events:
        groups.setdefault((e["source_service"], e["source_seq"]), []).append(e)
    for (svc, seq), es in groups.items():
        if len({canonical(x) for x in es}) > 1:
            es = sorted(es, key=lambda x: x["idempotency_key"])
            conflicts.append(
                {
                    "kind": "source_sequence_conflict",
                    "source_service": svc,
                    "source_seq": seq,
                    "winner": es[0]["idempotency_key"],
                    "discarded": [x["idempotency_key"] for x in es[1:]],
                }
            )
            losers.update(x["idempotency_key"] for x in es[1:])

    usable = [e for e in events if e["idempotency_key"] not in losers]
    by_key = {e["idempotency_key"]: e for e in usable}

    # 2-3. causality-aware fixpoint application
    state: dict = {"status": None, "steps": {}}
    applied: list[dict] = []
    applied_keys: set[str] = set()
    pending = dict(by_key)
    while True:
        ready = [e for e in pending.values() if all(d in applied_keys for d in e["causal_deps"])]
        if not ready:
            break
        ready.sort(key=order_key)
        for e in ready:
            _apply(state, e)
            applied.append(e)
            applied_keys.add(e["idempotency_key"])
            del pending[e["idempotency_key"]]

    blocked = []
    for _, e in sorted(pending.items(), key=lambda kv: order_key(kv[1])):
        missing = [d for d in e["causal_deps"] if d not in by_key]
        waiting = [d for d in e["causal_deps"] if d in by_key and d not in applied_keys]
        blocked.append(
            {
                "idempotency_key": e["idempotency_key"],
                "task_id": e["task_id"],
                "step_id": e.get("step_id"),
                "event_type": e["event_type"],
                "reason": "missing_dependency" if missing else "dependency_blocked",
                "missing_deps": missing,
                "waiting_on": waiting,
            }
        )

    # 4. contradictory results for the same step
    seen: dict[str, tuple] = {}
    for e in applied:
        if e["event_type"] == "STEP_COMPLETED" and e.get("step_id"):
            out = json.dumps(e["payload"].get("output"), sort_keys=True, default=str)
            prev = seen.get(e["step_id"])
            if prev is not None and prev[0] != out:
                conflicts.append(
                    {
                        "kind": "step_result_conflict",
                        "step_id": e["step_id"],
                        "winner": e["idempotency_key"],
                        "discarded": [prev[1]],
                        "note": "later event in deterministic order wins",
                    }
                )
            seen[e["step_id"]] = (out, e["idempotency_key"])

    timeline = [dict(e, order=i) for i, e in enumerate(applied)]
    return {"state": state, "timeline": timeline, "blocked": blocked, "conflicts": conflicts}


def effective_events(base_events: list[dict], branch_chain: list[dict]) -> list[dict]:
    """Compute the branch-local event view.

    The branch substitutes the terminal (STEP_COMPLETED/STEP_FAILED) event of
    `replace_step_id` with the branch's replacement. The replacement keeps the
    original event's idempotency key and causal dependencies, so downstream
    events that causally depend on it still resolve and are re-reduced
    ("downstream recompute"). If the step has no terminal event yet, a
    synthetic branch-local event is appended instead.

    `extra_events` of each branch are appended as branch-local events (e.g.
    re-executed downstream results). Raw events are never mutated; every
    branch level derives its own view from its parent's view.
    """
    events = [dict(e) for e in base_events]
    for br in branch_chain:
        replacement = br["replacement"]
        if isinstance(replacement, str):
            replacement = json.loads(replacement)
        extra = br.get("extra_events") or []
        if isinstance(extra, str):
            extra = json.loads(extra)

        target_key = None
        for e in sorted(events, key=order_key):
            if e.get("step_id") == br["replace_step_id"] and e["event_type"] in TERMINAL_STEP_EVENTS:
                target_key = e["idempotency_key"]
                break

        if target_key is not None:
            substituted = []
            for e in events:
                if e["idempotency_key"] == target_key:
                    sub = dict(e)
                    sub["event_type"] = "STEP_COMPLETED"
                    sub["payload"] = {"output": replacement.get("output")}
                    if replacement.get("event_time"):
                        sub["event_time"] = replacement["event_time"]
                    sub["branch_override"] = br["id"]
                    substituted.append(sub)
                else:
                    substituted.append(e)
            events = substituted
        else:
            events = events + [
                {
                    "task_id": br["task_id"],
                    "source_service": f"branch:{br['name']}",
                    "source_seq": 0,
                    "event_time": replacement.get("event_time") or "9999-12-31T00:00:00Z",
                    "event_type": "STEP_COMPLETED",
                    "step_id": br["replace_step_id"],
                    "payload": {"output": replacement.get("output")},
                    "idempotency_key": f"branch:{br['id']}:replacement",
                    "causal_deps": [],
                    "branch_override": br["id"],
                }
            ]

        events.extend(dict(e) for e in extra)
    return events


def diff_states(origin: dict, branch: dict) -> list[dict]:
    """Field-level diff between two reduced states."""
    changes = []
    if origin["status"] != branch["status"]:
        changes.append({"path": "status", "from": origin["status"], "to": branch["status"]})
    for sid in sorted(set(origin["steps"]) | set(branch["steps"])):
        sa = origin["steps"].get(sid) or {}
        sb = branch["steps"].get(sid) or {}
        for field in ("status", "output", "error"):
            if sa.get(field) != sb.get(field):
                changes.append({"path": f"steps.{sid}.{field}", "from": sa.get(field), "to": sb.get(field)})
    return changes
