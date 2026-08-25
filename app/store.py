import json
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from . import config
from .db import get_conn, row_to_event, write_transaction


def _now():
    return datetime.now(timezone.utc).isoformat()


def _new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


def main_branch_id(task_id: str) -> str:
    return f"{config.MAIN_BRANCH}:{task_id}"


def ensure_main_branch(task_id: str, db_path: Optional[str] = None) -> str:
    bid = main_branch_id(task_id)
    with write_transaction(db_path) as conn:
        row = conn.execute(
            "SELECT branch_id FROM branches WHERE branch_id = ? AND task_id = ?",
            (bid, task_id),
        ).fetchone()
        if row:
            return row["branch_id"]
        conn.execute(
            "INSERT INTO branches (branch_id, task_id, parent_branch_id, fork_point_event_id, replaced_event_id, label, created_at) VALUES (?,?,?,?,?,?,?)",
            (bid, task_id, None, None, None, config.MAIN_BRANCH, _now()),
        )
        return bid


def get_branch(branch_id: str, db_path: Optional[str] = None) -> Optional[Dict[str, Any]]:
    with get_conn(db_path) as conn:
        row = conn.execute("SELECT * FROM branches WHERE branch_id = ?", (branch_id,)).fetchone()
        if not row:
            return None
        return dict(row)


def list_branches(task_id: str, db_path: Optional[str] = None) -> List[Dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM branches WHERE task_id = ? ORDER BY created_at", (task_id,)
        ).fetchall()
        return [dict(r) for r in rows]


def list_tasks(db_path: Optional[str] = None) -> List[str]:
    with get_conn(db_path) as conn:
        rows = conn.execute("SELECT DISTINCT task_id FROM events ORDER BY task_id").fetchall()
        return [r["task_id"] for r in rows]


def find_idempotent_event(
    branch_id: str, idempotency_key: str, db_path: Optional[str] = None
) -> Optional[str]:
    with get_conn(db_path) as conn:
        row = conn.execute(
            "SELECT event_id FROM branch_idempotency WHERE branch_id = ? AND idempotency_key = ?",
            (branch_id, idempotency_key),
        ).fetchone()
        return row["event_id"] if row else None


def insert_event(
    task_id: str,
    branch_id: str,
    event_in: Dict[str, Any],
    event_id: Optional[str] = None,
    inherited: bool = False,
    origin_branch_id: Optional[str] = None,
    db_path: Optional[str] = None,
) -> str:
    eid = event_id or _new_id("evt")
    with write_transaction(db_path) as conn:
        existing = conn.execute(
            "SELECT 1 FROM events WHERE event_id = ?", (eid,)
        ).fetchone()
        if existing:
            return eid
        conn.execute(
            "INSERT INTO events (event_id, task_id, source_service, source_seq, event_time, event_type, idempotency_key, payload, origin_branch_id, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                eid,
                task_id,
                event_in["source_service"],
                event_in["source_seq"],
                event_in["event_time"],
                event_in["event_type"],
                event_in["idempotency_key"],
                json.dumps(event_in.get("payload") or {}),
                origin_branch_id or branch_id,
                _now(),
            ),
        )
        conn.execute(
            "INSERT OR IGNORE INTO branch_events (branch_id, event_id, inherited) VALUES (?,?,?)",
            (branch_id, eid, 1 if inherited else 0),
        )
        for dep in event_in.get("causal_deps") or []:
            conn.execute(
                "INSERT OR IGNORE INTO event_deps (event_id, dep_source_service, dep_source_seq) VALUES (?,?,?)",
                (eid, dep["source_service"], dep["source_seq"]),
            )
        conn.execute(
            "INSERT INTO branch_idempotency (branch_id, idempotency_key, event_id) VALUES (?,?,?)",
            (branch_id, event_in["idempotency_key"], eid),
        )
    return eid


def copy_event_to_branch(
    event_id: str,
    dest_branch_id: str,
    inherited: bool = True,
    db_path: Optional[str] = None,
) -> bool:
    with write_transaction(db_path) as conn:
        ev = conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
        if not ev:
            return False
        exists = conn.execute(
            "SELECT 1 FROM branch_events WHERE branch_id = ? AND event_id = ?",
            (dest_branch_id, event_id),
        ).fetchone()
        if exists:
            return True
        clash = conn.execute(
            "SELECT event_id FROM branch_idempotency WHERE branch_id = ? AND idempotency_key = ?",
            (dest_branch_id, ev["idempotency_key"]),
        ).fetchone()
        if clash and clash["event_id"] != event_id:
            raise ValueError(
                f"Idempotency key {ev['idempotency_key']} already used by {clash['event_id']} in branch {dest_branch_id}"
            )
        conn.execute(
            "INSERT INTO branch_events (branch_id, event_id, inherited) VALUES (?,?,?)",
            (dest_branch_id, event_id, 1 if inherited else 0),
        )
        conn.execute(
            "INSERT OR IGNORE INTO branch_idempotency (branch_id, idempotency_key, event_id) VALUES (?,?,?)",
            (dest_branch_id, ev["idempotency_key"], event_id),
        )
        return True


def remove_event_from_branch(
    event_id: str, branch_id: str, db_path: Optional[str] = None
) -> None:
    with write_transaction(db_path) as conn:
        conn.execute(
            "DELETE FROM branch_events WHERE branch_id = ? AND event_id = ?",
            (branch_id, event_id),
        )
        ev = conn.execute("SELECT idempotency_key FROM events WHERE event_id = ?", (event_id,)).fetchone()
        if ev:
            conn.execute(
                "DELETE FROM branch_idempotency WHERE branch_id = ? AND event_id = ?",
                (branch_id, event_id),
            )


def create_branch(
    task_id: str,
    parent_branch_id: str,
    fork_point_event_id: Optional[str],
    replaced_event_id: Optional[str],
    label: str,
    db_path: Optional[str] = None,
) -> str:
    branch_id = _new_id("br")
    with write_transaction(db_path) as conn:
        conn.execute(
            "INSERT INTO branches (branch_id, task_id, parent_branch_id, fork_point_event_id, replaced_event_id, label, created_at) VALUES (?,?,?,?,?,?,?)",
            (branch_id, task_id, parent_branch_id, fork_point_event_id, replaced_event_id, label, _now()),
        )
    return branch_id


def list_branch_events(branch_id: str, db_path: Optional[str] = None) -> List[Dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT e.* FROM events e JOIN branch_events be ON e.event_id = be.event_id WHERE be.branch_id = ? ORDER BY e.event_time, e.event_id",
            (branch_id,),
        ).fetchall()
        events = []
        for r in rows:
            ev = row_to_event(r)
            deps = conn.execute(
                "SELECT dep_source_service, dep_source_seq FROM event_deps WHERE event_id = ?",
                (ev["event_id"],),
            ).fetchall()
            ev["causal_deps"] = [
                {"source_service": d["dep_source_service"], "source_seq": d["dep_source_seq"]}
                for d in deps
            ]
            events.append(ev)
        return events


def get_event(event_id: str, db_path: Optional[str] = None) -> Optional[Dict[str, Any]]:
    with get_conn(db_path) as conn:
        r = conn.execute("SELECT * FROM events WHERE event_id = ?", (event_id,)).fetchone()
        if not r:
            return None
        ev = row_to_event(r)
        deps = conn.execute(
            "SELECT dep_source_service, dep_source_seq FROM event_deps WHERE event_id = ?",
            (event_id,),
        ).fetchall()
        ev["causal_deps"] = [
            {"source_service": d["dep_source_service"], "source_seq": d["dep_source_seq"]}
            for d in deps
        ]
        return ev


def event_in_branch(event_id: str, branch_id: str, db_path: Optional[str] = None) -> bool:
    with get_conn(db_path) as conn:
        row = conn.execute(
            "SELECT 1 FROM branch_events WHERE branch_id = ? AND event_id = ?",
            (branch_id, event_id),
        ).fetchone()
        return row is not None


def list_all_events(task_id: str, db_path: Optional[str] = None) -> List[Dict[str, Any]]:
    with get_conn(db_path) as conn:
        rows = conn.execute(
            "SELECT * FROM events WHERE task_id = ? ORDER BY event_time, event_id", (task_id,)
        ).fetchall()
        out = []
        for r in rows:
            ev = row_to_event(r)
            deps = conn.execute(
                "SELECT dep_source_service, dep_source_seq FROM event_deps WHERE event_id = ?",
                (ev["event_id"],),
            ).fetchall()
            ev["causal_deps"] = [
                {"source_service": d["dep_source_service"], "source_seq": d["dep_source_seq"]}
                for d in deps
            ]
            out.append(ev)
        return out
