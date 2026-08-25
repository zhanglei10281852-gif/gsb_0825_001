from collections import defaultdict, deque
from typing import Any, Dict, List, Optional, Set, Tuple

TERMINAL_TASK_STATUSES = {"COMPLETED", "FAILED"}
EVENT_TYPES = {
    "TASK_STARTED",
    "STEP_STARTED",
    "STEP_COMPLETED",
    "STEP_FAILED",
    "TASK_COMPLETED",
    "TASK_FAILED",
}


def _build_dag(events: List[Dict[str, Any]]):
    by_id: Dict[str, Dict[str, Any]] = {e["event_id"]: e for e in events}
    by_source_seq: Dict[Tuple[str, int], List[str]] = defaultdict(list)
    for e in events:
        by_source_seq[(e["source_service"], e["source_seq"])].append(e["event_id"])

    outgoing: Dict[str, Set[str]] = {eid: set() for eid in by_id}
    incoming: Dict[str, Set[str]] = {eid: set() for eid in by_id}
    unresolved: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    contradictions: List[Dict[str, Any]] = []

    for key, eids in by_source_seq.items():
        if len(eids) > 1:
            eids_sorted = sorted(eids)
            contradictions.append(
                {
                    "code": "DUPLICATE_SOURCE_SEQ",
                    "message": f"Multiple events share source {key[0]} seq {key[1]}",
                    "event_ids": eids_sorted,
                }
            )

    for e in events:
        eid = e["event_id"]
        for dep in e.get("causal_deps") or []:
            candidates = by_source_seq.get((dep["source_service"], dep["source_seq"]), [])
            if candidates:
                resolved = sorted(candidates)[0]
                if resolved != eid and resolved not in incoming[eid]:
                    incoming[eid].add(resolved)
                    outgoing[resolved].add(eid)
            else:
                unresolved[eid].append(dep)

    by_source: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for e in events:
        by_source[e["source_service"]].append(e)
    for src, evs in by_source.items():
        evs_sorted = sorted(evs, key=lambda x: (x["source_seq"], x["event_id"]))
        prev = None
        for e in evs_sorted:
            if prev is not None and prev["source_seq"] < e["source_seq"]:
                if prev["event_id"] not in incoming[e["event_id"]]:
                    incoming[e["event_id"]].add(prev["event_id"])
                    outgoing[prev["event_id"]].add(e["event_id"])
            prev = e

    return by_id, outgoing, incoming, unresolved, contradictions


def _topological_sort(by_id, outgoing, incoming, unresolved):
    indegree: Dict[str, int] = {eid: len(inc) for eid, inc in incoming.items()}
    for eid, deps in unresolved.items():
        indegree[eid] = indegree.get(eid, 0) + len(deps)

    ready = []
    for eid, deg in indegree.items():
        if deg == 0:
            ready.append(eid)

    applied: List[str] = []
    ready.sort(key=lambda eid: (by_id[eid]["event_time"], eid))
    queue = deque(ready)
    enqueued: Set[str] = set(ready)

    while queue:
        eid = queue.popleft()
        applied.append(eid)
        for nxt in sorted(outgoing.get(eid, set()), key=lambda x: (by_id[x]["event_time"], x)):
            indegree[nxt] -= 1
            if indegree[nxt] == 0 and nxt not in enqueued:
                enqueued.add(nxt)
                queue.append(nxt)

    unapplied = [eid for eid in by_id if eid not in enqueued]
    blocked = []
    cycle_nodes = []
    for eid in unapplied:
        if unresolved.get(eid):
            blocked.append(eid)
        else:
            cycle_nodes.append(eid)

    return applied, blocked, cycle_nodes


class _StateMachine:
    def __init__(self):
        self.task_status = "PENDING"
        self.task_result = None
        self.task_error = None
        self.steps: Dict[str, Dict[str, Any]] = {}
        self.timeline: List[Dict[str, Any]] = []
        self.contradictions: List[Dict[str, Any]] = []
        self._order = 0

    def _add_contradiction(self, code, message, event_ids):
        self.contradictions.append(
            {"code": code, "message": message, "event_ids": event_ids}
        )

    def apply(self, event: Dict[str, Any]):
        self._order += 1
        etype = event["event_type"]
        eid = event["event_id"]
        payload = event.get("payload") or {}
        step_id = payload.get("step_id")
        effects: Dict[str, Any] = {}
        summary = ""

        if etype not in EVENT_TYPES:
            self._add_contradiction(
                "UNKNOWN_EVENT_TYPE", f"Unknown event type: {etype}", [eid]
            )
            summary = f"Unknown event type {etype}"
            self.timeline.append(self._entry(event, step_id, summary, effects))
            return

        if etype != "TASK_STARTED" and self.task_status == "PENDING":
            self._add_contradiction(
                "EVENT_BEFORE_START",
                f"Event {etype} received before TASK_STARTED",
                [eid],
            )

        if self.task_status in TERMINAL_TASK_STATUSES and etype not in {
            "TASK_COMPLETED",
            "TASK_FAILED",
        }:
            self._add_contradiction(
                "EVENT_AFTER_TERMINAL",
                f"Event {etype} applied after task reached {self.task_status}",
                [eid],
            )

        if etype == "TASK_STARTED":
            if self.task_status != "PENDING":
                self._add_contradiction(
                    "TASK_ALREADY_STARTED",
                    f"TASK_STARTED received while task is {self.task_status}",
                    [eid],
                )
            else:
                self.task_status = "RUNNING"
                effects["task_status"] = "RUNNING"
            summary = "Task started"

        elif etype == "STEP_STARTED":
            if not step_id:
                self._add_contradiction(
                    "MISSING_STEP_ID", "STEP_STARTED missing step_id", [eid]
                )
            else:
                existing = self.steps.get(step_id)
                if existing and existing["status"] != "PENDING":
                    self._add_contradiction(
                        "STEP_ALREADY_STARTED",
                        f"Step {step_id} already in status {existing['status']}",
                        [eid],
                    )
                else:
                    self.steps[step_id] = {
                        "step_id": step_id,
                        "step_name": payload.get("step_name"),
                        "status": "RUNNING",
                        "started_at": event["event_time"],
                        "completed_at": None,
                        "result": None,
                        "error": None,
                        "source_event_ids": [eid],
                    }
                    effects["step"] = step_id
                    effects["status"] = "RUNNING"
                if existing:
                    existing["source_event_ids"].append(eid)
            summary = f"Step {step_id} started"

        elif etype == "STEP_COMPLETED":
            if not step_id:
                self._add_contradiction(
                    "MISSING_STEP_ID", "STEP_COMPLETED missing step_id", [eid]
                )
            else:
                step = self.steps.get(step_id)
                if not step or step["status"] != "RUNNING":
                    self._add_contradiction(
                        "COMPLETING_NON_RUNNING_STEP",
                        f"Step {step_id} cannot complete (status={step['status'] if step else 'MISSING'})",
                        [eid],
                    )
                    if step:
                        step["source_event_ids"].append(eid)
                else:
                    step["status"] = "COMPLETED"
                    step["completed_at"] = event["event_time"]
                    step["result"] = payload.get("result")
                    step["source_event_ids"].append(eid)
                    effects["step"] = step_id
                    effects["status"] = "COMPLETED"
                    effects["result"] = payload.get("result")
            summary = f"Step {step_id} completed"

        elif etype == "STEP_FAILED":
            if not step_id:
                self._add_contradiction(
                    "MISSING_STEP_ID", "STEP_FAILED missing step_id", [eid]
                )
            else:
                step = self.steps.get(step_id)
                if not step or step["status"] != "RUNNING":
                    self._add_contradiction(
                        "FAILING_NON_RUNNING_STEP",
                        f"Step {step_id} cannot fail (status={step['status'] if step else 'MISSING'})",
                        [eid],
                    )
                    if step:
                        step["source_event_ids"].append(eid)
                else:
                    step["status"] = "FAILED"
                    step["completed_at"] = event["event_time"]
                    step["error"] = payload.get("error")
                    step["source_event_ids"].append(eid)
                    effects["step"] = step_id
                    effects["status"] = "FAILED"
                    effects["error"] = payload.get("error")
            summary = f"Step {step_id} failed"

        elif etype == "TASK_COMPLETED":
            if self.task_status != "RUNNING":
                self._add_contradiction(
                    "TASK_NOT_RUNNING",
                    f"TASK_COMPLETED while task is {self.task_status}",
                    [eid],
                )
            running_steps = [s["step_id"] for s in self.steps.values() if s["status"] == "RUNNING"]
            if running_steps:
                self._add_contradiction(
                    "TASK_COMPLETED_WITH_RUNNING_STEPS",
                    f"TASK_COMPLETED while steps still running: {running_steps}",
                    [eid],
                )
            self.task_status = "COMPLETED"
            self.task_result = payload.get("result")
            effects["task_status"] = "COMPLETED"
            effects["result"] = payload.get("result")
            summary = "Task completed"

        elif etype == "TASK_FAILED":
            if self.task_status in TERMINAL_TASK_STATUSES:
                self._add_contradiction(
                    "TASK_ALREADY_TERMINAL",
                    f"TASK_FAILED while task is {self.task_status}",
                    [eid],
                )
            self.task_status = "FAILED"
            self.task_error = payload.get("error")
            effects["task_status"] = "FAILED"
            effects["error"] = payload.get("error")
            summary = "Task failed"

        self.timeline.append(self._entry(event, step_id, summary, effects))

    def _entry(self, event, step_id, summary, effects):
        return {
            "order": self._order,
            "event_id": event["event_id"],
            "event_type": event["event_type"],
            "event_time": event["event_time"],
            "source_service": event["source_service"],
            "source_seq": event["source_seq"],
            "step_id": step_id,
            "summary": summary,
            "effects": effects,
        }


def reconstruct(
    branch_id: str, task_id: str, events: List[Dict[str, Any]]
) -> Dict[str, Any]:
    by_id, outgoing, incoming, unresolved, dag_contradictions = _build_dag(events)

    applied_ids, blocked_ids, cycle_ids = _topological_sort(
        by_id, outgoing, incoming, unresolved
    )

    sm = _StateMachine()
    for eid in applied_ids:
        sm.apply(by_id[eid])

    contradictions = list(dag_contradictions)
    contradictions.extend(sm.contradictions)

    if cycle_ids:
        contradictions.append(
            {
                "code": "CAUSAL_CYCLE",
                "message": "Causal dependency cycle detected; these events cannot be ordered",
                "event_ids": sorted(cycle_ids),
            }
        )

    blocked_events = []
    for eid in sorted(blocked_ids, key=lambda x: (by_id[x]["event_time"], x)):
        e = by_id[eid]
        missing = unresolved.get(eid, [])
        blocked_events.append(
            {
                "event_id": eid,
                "event_type": e["event_type"],
                "source_service": e["source_service"],
                "source_seq": e["source_seq"],
                "reason": "Waiting for causal dependencies",
                "missing_deps": missing,
            }
        )

    for eid in cycle_ids:
        e = by_id[eid]
        blocked_events.append(
            {
                "event_id": eid,
                "event_type": e["event_type"],
                "source_service": e["source_service"],
                "source_seq": e["source_seq"],
                "reason": "Blocked by causal cycle",
                "missing_deps": [],
            }
        )

    steps = [sm.steps[sid] for sid in sorted(sm.steps.keys())]

    return {
        "branch_id": branch_id,
        "task_id": task_id,
        "task_status": sm.task_status,
        "task_result": sm.task_result,
        "task_error": sm.task_error,
        "steps": steps,
        "timeline": sm.timeline,
        "blocked": blocked_events,
        "contradictions": contradictions,
        "stats": {
            "total_events": len(events),
            "applied": len(applied_ids),
            "blocked": len(blocked_events),
            "contradiction_count": len(contradictions),
        },
        "fully_applied": len(blocked_events) == 0 and len(contradictions) == 0,
    }


def diff_states(base: Dict[str, Any], target: Dict[str, Any]) -> Dict[str, Any]:
    step_diffs = []
    base_steps = {s["step_id"]: s for s in base["steps"]}
    target_steps = {s["step_id"]: s for s in target["steps"]}
    all_step_ids = sorted(set(base_steps) | set(target_steps))
    for sid in all_step_ids:
        b = base_steps.get(sid)
        t = target_steps.get(sid)
        changes = {}
        if b is None:
            changes["status"] = {"base": None, "target": t["status"]}
        elif t is None:
            changes["status"] = {"base": b["status"], "target": None}
        else:
            for field in ("status", "result", "error"):
                bv = b.get(field)
                tv = t.get(field)
                if bv != tv:
                    changes[field] = {"base": bv, "target": tv}
        if changes:
            step_diffs.append({"step_id": sid, "changes": changes})

    base_events = {e["event_id"] for e in base["timeline"]}
    target_events = {e["event_id"] for e in target["timeline"]}

    divergence = None
    base_tl = base["timeline"]
    target_tl = target["timeline"]
    for i in range(min(len(base_tl), len(target_tl))):
        if base_tl[i]["event_id"] != target_tl[i]["event_id"]:
            divergence = target_tl[i]["event_id"]
            break
    if divergence is None and len(base_tl) != len(target_tl):
        longer = target_tl if len(target_tl) > len(base_tl) else base_tl
        if len(longer) > min(len(base_tl), len(target_tl)):
            divergence = longer[min(len(base_tl), len(target_tl))]["event_id"]

    summary_parts = []
    if base["task_status"] != target["task_status"]:
        summary_parts.append(
            f"task status {base['task_status']} -> {target['task_status']}"
        )
    if step_diffs:
        summary_parts.append(f"{len(step_diffs)} step(s) differ")
    only_base = sorted(base_events - target_events)
    only_target = sorted(target_events - base_events)
    if only_base:
        summary_parts.append(f"{len(only_base)} event(s) only in base")
    if only_target:
        summary_parts.append(f"{len(only_target)} event(s) only in target")
    summary = "; ".join(summary_parts) if summary_parts else "no differences"

    return {
        "base_branch_id": base["branch_id"],
        "target_branch_id": target["branch_id"],
        "task_status_changed": base["task_status"] != target["task_status"],
        "base_task_status": base["task_status"],
        "target_task_status": target["task_status"],
        "step_diffs": step_diffs,
        "events_only_in_base": only_base,
        "events_only_in_target": only_target,
        "divergence_event_id": divergence,
        "summary": summary,
    }
