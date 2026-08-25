"""Persistence operations: idempotent ingest, branch registry, queries."""

from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone

from . import db
from .reducer import canonical


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Store:
    def __init__(self, path: str):
        self.conn = db.connect(path)
        self.lock = threading.Lock()

    # ---------------- events ----------------

    def ingest(self, events: list[dict]) -> dict:
        """Append events idempotently. Same idempotency key => stored once.

        A repeated key with identical content is a no-op duplicate; a repeated
        key with different content is rejected and recorded for the conflicts
        API. All inserts run in one transaction under a write lock, so
        concurrent reporters cannot create duplicate state.
        """
        accepted: list[str] = []
        duplicates = 0
        rejected: list[str] = []
        with self.lock:
            with self.conn:
                for e in events:
                    row = self.conn.execute(
                        "SELECT * FROM events WHERE idempotency_key = ?",
                        (e["idempotency_key"],),
                    ).fetchone()
                    if row is not None:
                        duplicates += 1
                        if canonical(self._row_to_event(row)) != canonical(e):
                            self.conn.execute(
                                "INSERT INTO rejected_events (task_id, idempotency_key, attempt, received_at)"
                                " VALUES (?, ?, ?, ?)",
                                (e["task_id"], e["idempotency_key"], json.dumps(e, sort_keys=True), _now()),
                            )
                            rejected.append(e["idempotency_key"])
                        continue
                    self.conn.execute(
                        "INSERT INTO events (task_id, source_service, source_seq, event_time, event_type,"
                        " step_id, payload, idempotency_key, causal_deps, received_at)"
                        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            e["task_id"],
                            e["source_service"],
                            e["source_seq"],
                            e["event_time"],
                            e["event_type"],
                            e.get("step_id"),
                            json.dumps(e.get("payload") or {}, sort_keys=True),
                            e["idempotency_key"],
                            json.dumps(e.get("causal_deps") or []),
                            _now(),
                        ),
                    )
                    accepted.append(e["idempotency_key"])
        return {"accepted": accepted, "duplicates": duplicates, "rejected": rejected}

    def list_events(self, task_id: str) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM events WHERE task_id = ? ORDER BY id", (task_id,)
        ).fetchall()
        return [self._row_to_event(r) for r in rows]

    def list_rejected(self, task_id: str) -> list[dict]:
        rows = self.conn.execute(
            "SELECT * FROM rejected_events WHERE task_id = ? ORDER BY id", (task_id,)
        ).fetchall()
        return [
            {
                "task_id": r["task_id"],
                "idempotency_key": r["idempotency_key"],
                "attempt": json.loads(r["attempt"]),
                "received_at": r["received_at"],
            }
            for r in rows
        ]

    @staticmethod
    def _row_to_event(r) -> dict:
        return {
            "task_id": r["task_id"],
            "source_service": r["source_service"],
            "source_seq": r["source_seq"],
            "event_time": r["event_time"],
            "event_type": r["event_type"],
            "step_id": r["step_id"],
            "payload": json.loads(r["payload"]),
            "idempotency_key": r["idempotency_key"],
            "causal_deps": json.loads(r["causal_deps"]),
            "received_at": r["received_at"],
        }

    # ---------------- branches ----------------

    def create_branch(self, task_id: str, parent_branch_id: str | None, body: dict) -> dict:
        """Create a branch idempotently; replaying the same idempotency key
        returns the existing branch instead of creating a duplicate."""
        with self.lock:
            with self.conn:
                row = self.conn.execute(
                    "SELECT * FROM branches WHERE idempotency_key = ?", (body["idempotency_key"],)
                ).fetchone()
                if row is not None:
                    result = self._row_to_branch(row)
                    result["idempotent_replay"] = True
                    return result
                branch_id = uuid.uuid4().hex
                self.conn.execute(
                    "INSERT INTO branches (id, task_id, parent_branch_id, name, replace_step_id,"
                    " replacement, extra_events, idempotency_key, created_at)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        branch_id,
                        task_id,
                        parent_branch_id,
                        body["name"],
                        body["replace_step_id"],
                        json.dumps(body.get("replacement") or {}, sort_keys=True),
                        json.dumps(body.get("extra_events") or [], sort_keys=True),
                        body["idempotency_key"],
                        _now(),
                    ),
                )
        result = self.get_branch(branch_id)
        result["idempotent_replay"] = False
        return result

    def get_branch(self, branch_id: str) -> dict | None:
        row = self.conn.execute("SELECT * FROM branches WHERE id = ?", (branch_id,)).fetchone()
        return self._row_to_branch(row) if row else None

    def branch_chain(self, branch_id: str) -> list[dict]:
        """Root-to-leaf chain of branch definitions ending at branch_id."""
        chain = []
        b = self.get_branch(branch_id)
        while b is not None:
            chain.append(b)
            b = self.get_branch(b["parent_branch_id"]) if b["parent_branch_id"] else None
        return list(reversed(chain))

    @staticmethod
    def _row_to_branch(r) -> dict:
        return {
            "id": r["id"],
            "task_id": r["task_id"],
            "parent_branch_id": r["parent_branch_id"],
            "name": r["name"],
            "replace_step_id": r["replace_step_id"],
            "replacement": json.loads(r["replacement"]),
            "extra_events": json.loads(r["extra_events"]),
            "idempotency_key": r["idempotency_key"],
            "created_at": r["created_at"],
        }
