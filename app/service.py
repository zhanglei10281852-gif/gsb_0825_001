import sqlite3
from typing import Any, Dict, List, Optional, Set

from . import config, store
from .reconstruct import _build_dag, diff_states, reconstruct


class ServiceError(Exception):
    def __init__(self, status_code: int, message: str):
        self.status_code = status_code
        self.message = message
        super().__init__(message)


def _event_in_to_dict(event_in) -> Dict[str, Any]:
    return {
        "source_service": event_in.source_service,
        "source_seq": event_in.source_seq,
        "event_time": event_in.event_time,
        "event_type": event_in.event_type,
        "idempotency_key": event_in.idempotency_key,
        "causal_deps": [d.model_dump() for d in event_in.causal_deps],
        "payload": event_in.payload,
    }


def _resolve_branch(task_id: str, branch_id: str, *, create: bool = False) -> str:
    main_id = store.main_branch_id(task_id)
    if branch_id == config.MAIN_BRANCH or branch_id == main_id:
        if create:
            return store.ensure_main_branch(task_id)
        return main_id
    return branch_id


def resolve_branch_alias(task_id: str, branch_id: str, db_path: Optional[str] = None) -> str:
    bid = _resolve_branch(task_id, branch_id, create=False)
    branch = store.get_branch(bid, db_path)
    if not branch:
        raise ServiceError(404, f"Branch {branch_id} not found")
    if branch["task_id"] != task_id:
        raise ServiceError(400, "Branch does not belong to this task")
    return bid


def get_state(branch_id: str, db_path: Optional[str] = None) -> Dict[str, Any]:
    branch = store.get_branch(branch_id, db_path)
    if not branch:
        raise ServiceError(404, f"Branch {branch_id} not found")
    events = store.list_branch_events(branch_id, db_path)
    return reconstruct(branch_id, branch["task_id"], events)


def ingest_event(
    task_id: str,
    branch_id: str,
    event_in,
    db_path: Optional[str] = None,
) -> Dict[str, Any]:
    bid = _resolve_branch(task_id, branch_id, create=True)
    if branch_id != config.MAIN_BRANCH:
        branch = store.get_branch(bid, db_path)
        if not branch:
            raise ServiceError(404, f"Branch {branch_id} not found")
        if branch["task_id"] != task_id:
            raise ServiceError(400, "Branch does not belong to this task")

    event_dict = _event_in_to_dict(event_in)

    existing = store.find_idempotent_event(bid, event_dict["idempotency_key"], db_path)
    if existing:
        state = get_state(bid, db_path)
        return {
            "status": "DUPLICATE",
            "event_id": existing,
            "duplicate": True,
            "state": state,
        }

    try:
        event_id = store.insert_event(
            task_id=task_id,
            branch_id=bid,
            event_in=event_dict,
            db_path=db_path,
        )
    except sqlite3.IntegrityError:
        existing = store.find_idempotent_event(bid, event_dict["idempotency_key"], db_path)
        state = get_state(bid, db_path)
        return {
            "status": "DUPLICATE",
            "event_id": existing,
            "duplicate": True,
            "state": state,
        }

    state = get_state(bid, db_path)
    return {
        "status": "ACCEPTED",
        "event_id": event_id,
        "duplicate": False,
        "state": state,
    }


def _descendants(events: List[Dict[str, Any]], root_id: str) -> Set[str]:
    by_id, outgoing, _, _, _ = _build_dag(events)
    if root_id not in by_id:
        return set()
    visited: Set[str] = set()
    stack = [root_id]
    while stack:
        cur = stack.pop()
        for nxt in outgoing.get(cur, set()):
            if nxt not in visited:
                visited.add(nxt)
                stack.append(nxt)
    return visited


def create_branch(
    task_id: str,
    parent_branch_id: str,
    replaced_event_id: str,
    replacement,
    label: Optional[str] = None,
    db_path: Optional[str] = None,
) -> Dict[str, Any]:
    parent_branch_id = _resolve_branch(task_id, parent_branch_id, create=True)
    parent = store.get_branch(parent_branch_id, db_path)
    if not parent:
        raise ServiceError(404, f"Parent branch {parent_branch_id} not found")
    if parent["task_id"] != task_id:
        raise ServiceError(400, "Parent branch does not belong to this task")
    original = store.get_event(replaced_event_id, db_path)
    if not original:
        raise ServiceError(404, f"Replaced event {replaced_event_id} not found")
    if not store.event_in_branch(replaced_event_id, parent_branch_id, db_path):
        raise ServiceError(400, "Replaced event is not in parent branch")

    parent_events = store.list_branch_events(parent_branch_id, db_path)
    excluded = _descendants(parent_events, replaced_event_id)
    excluded.add(replaced_event_id)

    branch_label = label or f"replay of {replaced_event_id[:12]}"
    new_branch_id = store.create_branch(
        task_id=task_id,
        parent_branch_id=parent_branch_id,
        fork_point_event_id=replaced_event_id,
        replaced_event_id=replaced_event_id,
        label=branch_label,
        db_path=db_path,
    )

    for ev in parent_events:
        if ev["event_id"] not in excluded:
            store.copy_event_to_branch(ev["event_id"], new_branch_id, inherited=True, db_path=db_path)

    replacement_dict = _event_in_to_dict(replacement)
    replacement_dict["source_service"] = original["source_service"]
    replacement_dict["source_seq"] = original["source_seq"]
    if not replacement_dict.get("causal_deps"):
        replacement_dict["causal_deps"] = original.get("causal_deps") or []
    replacement_dict["idempotency_key"] = f"replay:{new_branch_id}:{replaced_event_id}"

    repl_id = store.insert_event(
        task_id=task_id,
        branch_id=new_branch_id,
        event_in=replacement_dict,
        origin_branch_id=new_branch_id,
        db_path=db_path,
    )

    return {
        "branch_id": new_branch_id,
        "parent_branch_id": parent_branch_id,
        "replaced_event_id": replaced_event_id,
        "replacement_event_id": repl_id,
        "label": branch_label,
        "excluded_event_ids": sorted(excluded),
        "state": get_state(new_branch_id, db_path),
    }


def _deps_resolve(event: Dict[str, Any], available: Set[str], events_by_id: Dict[str, Dict[str, Any]]) -> bool:
    for dep in event.get("causal_deps") or []:
        found = any(
            eid in available
            and ev["source_service"] == dep["source_service"]
            and ev["source_seq"] == dep["source_seq"]
            for eid, ev in events_by_id.items()
        )
        if not found:
            return False
    return True


def replay_event(
    branch_id: str, event_id: str, db_path: Optional[str] = None
) -> Dict[str, Any]:
    branch = store.get_branch(branch_id, db_path)
    if not branch:
        raise ServiceError(404, f"Branch {branch_id} not found")
    if event_id == branch["replaced_event_id"]:
        raise ServiceError(
            409, "Cannot replay the replaced event; it is superseded in this branch"
        )
    event = store.get_event(event_id, db_path)
    if not event:
        raise ServiceError(404, f"Event {event_id} not found")
    if store.event_in_branch(event_id, branch_id, db_path):
        return {"status": "ALREADY_PRESENT", "event_id": event_id, "state": get_state(branch_id, db_path)}
    parent = branch["parent_branch_id"]
    if parent and not store.event_in_branch(event_id, parent, db_path):
        raise ServiceError(400, "Event is not present in parent branch")
    current = store.list_branch_events(branch_id, db_path)
    available = {e["event_id"] for e in current}
    events_by_id = {e["event_id"]: e for e in current}
    if not _deps_resolve(event, available, events_by_id):
        raise ServiceError(409, "Event dependencies not satisfied in this branch")
    store.copy_event_to_branch(event_id, branch_id, inherited=True, db_path=db_path)
    return {"status": "REPLAYED", "event_id": event_id, "state": get_state(branch_id, db_path)}


def auto_replay_downstream(
    branch_id: str, db_path: Optional[str] = None
) -> Dict[str, Any]:
    branch = store.get_branch(branch_id, db_path)
    if not branch:
        raise ServiceError(404, f"Branch {branch_id} not found")
    parent_id = branch["parent_branch_id"]
    if not parent_id:
        return {"replayed": [], "state": get_state(branch_id, db_path)}

    replayed: List[str] = []
    while True:
        current = store.list_branch_events(branch_id, db_path)
        available = {e["event_id"] for e in current}
        events_by_id = {e["event_id"]: e for e in current}
        parent_events = store.list_branch_events(parent_id, db_path)
        candidates = [
            ev for ev in parent_events
            if ev["event_id"] not in available
            and ev["event_id"] != branch["replaced_event_id"]
        ]
        progress = False
        for ev in candidates:
            if _deps_resolve(ev, available, events_by_id):
                store.copy_event_to_branch(ev["event_id"], branch_id, inherited=True, db_path=db_path)
                replayed.append(ev["event_id"])
                available.add(ev["event_id"])
                events_by_id[ev["event_id"]] = ev
                progress = True
        if not progress:
            break

    return {"replayed": replayed, "state": get_state(branch_id, db_path)}


def diff_branches(
    base_branch_id: str, target_branch_id: str, db_path: Optional[str] = None
) -> Dict[str, Any]:
    base = get_state(base_branch_id, db_path)
    target = get_state(target_branch_id, db_path)
    return diff_states(base, target)
