"""HTTP API. All views are derived on read from the immutable event log,
so a restart never loses or corrupts state."""

from __future__ import annotations

import os

from fastapi import FastAPI, HTTPException

from . import reducer
from .models import BranchCreate, EventBatch
from .store import Store


def create_app(db_path: str) -> FastAPI:
    app = FastAPI(title="Distributed Task Event Replay Service")
    store = Store(db_path)

    # ---------------- ingest ----------------

    @app.post("/events")
    def post_events(batch: EventBatch):
        """Idempotent event ingest (safe to retry, safe under concurrency)."""
        return store.ingest([e.model_dump() for e in batch.events])

    # ---------------- task views ----------------

    @app.get("/tasks/{task_id}/events")
    def raw_events(task_id: str):
        """The immutable raw log (arrival order) plus rejected attempts."""
        return {
            "task_id": task_id,
            "events": store.list_events(task_id),
            "rejected": store.list_rejected(task_id),
        }

    def _task_reduction(task_id: str) -> dict:
        return reducer.reduce_events(store.list_events(task_id))

    @app.get("/tasks/{task_id}/timeline")
    def task_timeline(task_id: str):
        r = _task_reduction(task_id)
        return {
            "task_id": task_id,
            "timeline": r["timeline"],
            "blocked": r["blocked"],
        }

    @app.get("/tasks/{task_id}/state")
    def task_state(task_id: str):
        r = _task_reduction(task_id)
        return {
            "task_id": task_id,
            "status": r["state"]["status"],
            "steps": r["state"]["steps"],
            "applied_events": len(r["timeline"]),
            "blocked_events": len(r["blocked"]),
        }

    @app.get("/tasks/{task_id}/blocked")
    def task_blocked(task_id: str):
        r = _task_reduction(task_id)
        return {"task_id": task_id, "blocked": r["blocked"]}

    @app.get("/tasks/{task_id}/conflicts")
    def task_conflicts(task_id: str):
        r = _task_reduction(task_id)
        reuse = [
            {
                "kind": "idempotency_key_reuse",
                "idempotency_key": x["idempotency_key"],
                "attempt": x["attempt"],
            }
            for x in store.list_rejected(task_id)
        ]
        return {"task_id": task_id, "conflicts": r["conflicts"] + reuse}

    # ---------------- what-if branches ----------------

    @app.post("/tasks/{task_id}/branches", status_code=201)
    def create_task_branch(task_id: str, body: BranchCreate):
        return store.create_branch(task_id=task_id, parent_branch_id=None, body=body.model_dump())

    @app.post("/branches/{branch_id}/branches", status_code=201)
    def create_sub_branch(branch_id: str, body: BranchCreate):
        """Derive a new branch from an existing branch (nested replay)."""
        parent = store.get_branch(branch_id)
        if parent is None:
            raise HTTPException(404, f"branch {branch_id} not found")
        return store.create_branch(
            task_id=parent["task_id"], parent_branch_id=branch_id, body=body.model_dump()
        )

    def _branch_view(branch_id: str):
        chain = store.branch_chain(branch_id)
        if not chain:
            raise HTTPException(404, f"branch {branch_id} not found")
        base = store.list_events(chain[0]["task_id"])
        branch_reduction = reducer.reduce_events(reducer.effective_events(base, chain))
        origin_events = reducer.effective_events(base, chain[:-1]) if len(chain) > 1 else base
        origin_reduction = reducer.reduce_events(origin_events)
        return chain, branch_reduction, origin_reduction

    @app.get("/branches/{branch_id}/state")
    def branch_state(branch_id: str):
        chain, r, _ = _branch_view(branch_id)
        return {
            "branch_id": branch_id,
            "task_id": chain[0]["task_id"],
            "status": r["state"]["status"],
            "steps": r["state"]["steps"],
            "applied_events": len(r["timeline"]),
            "blocked_events": len(r["blocked"]),
        }

    @app.get("/branches/{branch_id}/timeline")
    def branch_timeline(branch_id: str):
        _, r, _ = _branch_view(branch_id)
        return {"branch_id": branch_id, "timeline": r["timeline"], "blocked": r["blocked"]}

    @app.get("/branches/{branch_id}/diff")
    def branch_diff(branch_id: str):
        """Field-level diff between this branch and its origin (task or parent branch)."""
        chain, r, origin = _branch_view(branch_id)
        if len(chain) > 1:
            origin_ref = {"type": "branch", "id": chain[-2]["id"]}
        else:
            origin_ref = {"type": "task", "id": chain[0]["task_id"]}
        return {
            "branch_id": branch_id,
            "origin": origin_ref,
            "changes": reducer.diff_states(origin["state"], r["state"]),
        }

    return app


app = create_app(os.environ.get("REPLAY_DB", "replay.db"))
