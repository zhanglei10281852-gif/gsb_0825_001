"""FastAPI 入口：事件上报、状态查询、假设回放分支 API。"""
from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException

from .branching import Branch, effective_events
from .config import BRANCH_TRUNK
from .models import BranchCreate, EventIn
from .projection import Event
from .storage import Database


def _dict_to_event(d: dict[str, Any]) -> Event:
    return Event(
        event_key=d["event_key"],
        task_id=d["task_id"],
        source_service=d["source_service"],
        source_seq=d["source_seq"],
        event_time=d["event_time"],
        event_type=d["event_type"],
        step_id=d.get("step_id"),
        payload=d.get("payload", {}),
        deps=d.get("deps", []),
    )


def _branch_from_detail(d: dict[str, Any]) -> Branch:
    repl = d["replacement"]
    return Branch(
        branch_id=d["branch_id"],
        task_id=d["task_id"],
        parent_branch_id=d["parent_branch_id"],
        fork_event_key=d["fork_event_key"],
        replacement_type=repl["event_type"],
        replacement_payload=repl.get("payload", {}),
        replacement_time=repl.get("event_time"),
        label=d.get("label"),
        created_at=d.get("created_at", ""),
    )


def _effective_stream(db: Database, task_id: str, branch_id: Optional[str]) -> list[Event]:
    """构造某分支（None=主干）的有效事件流，含分支虚拟事件。"""
    trunk = [_dict_to_event(d) for d in db.get_task_events(task_id)]
    if branch_id is None:
        return trunk
    details = {b["branch_id"]: b for b in db.list_branches(task_id)}
    if branch_id not in details:
        raise HTTPException(status_code=404, detail=f"分支不存在: {branch_id}")
    branches = {bid: _branch_from_detail(bd) for bid, bd in details.items()}
    return effective_events(trunk, branches[branch_id], branches)


def _timeline(db: Database, task_id: str, projection: dict[str, Any], branch_id: Optional[str]) -> dict[str, Any]:
    stream = _effective_stream(db, task_id, branch_id)
    by_key = {e.event_key: e for e in stream}
    entries: list[dict[str, Any]] = []
    for key in projection["order"]:
        e = by_key.get(key)
        if e is None:
            continue
        entries.append(
            {
                "event_key": e.event_key,
                "event_type": e.event_type,
                "step_id": e.step_id,
                "event_time": e.event_time,
                "source_service": e.source_service,
                "source_seq": e.source_seq,
                "payload": e.payload,
                "deps": e.deps,
                "state": "applied",
                "synthetic": e.synthetic,
            }
        )
    blocked_keys = {b["event_key"] for b in projection["blocked"]}
    for e in stream:
        if e.event_key in blocked_keys:
            entries.append(
                {
                    "event_key": e.event_key,
                    "event_type": e.event_type,
                    "step_id": e.step_id,
                    "event_time": e.event_time,
                    "source_service": e.source_service,
                    "source_seq": e.source_seq,
                    "payload": e.payload,
                    "deps": e.deps,
                    "state": "blocked",
                    "synthetic": e.synthetic,
                }
            )
    return {
        "task_id": task_id,
        "branch_id": branch_id or BRANCH_TRUNK,
        "timeline": entries,
        "blockers": projection["blocked"],
        "contradictions": projection["contradictions"],
    }


def create_app(db_path: Optional[str] = None) -> FastAPI:
    db = Database(db_path) if db_path else Database()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # 启动即从不可变事件日志重建全部状态：崩溃/中止后恢复，不会产生重复状态
        db.rebuild_all()
        yield

    app = FastAPI(
        title="分布式任务事件回放服务",
        version="1.0.0",
        description="事件溯源 + 确定性状态投影 + 假设回放分支（本地 SQLite，无外部依赖）",
        lifespan=lifespan,
    )
    app.state.db = db

    @app.get("/health")
    def health() -> dict[str, Any]:
        return {"status": "ok", "counts": db.counts()}

    @app.post("/api/events")
    def report_event(event: EventIn) -> dict[str, Any]:
        results = db.add_events([event])
        r = results[0]
        state = db.get_task_state(event.task_id)
        return {
            "result": r.model_dump(),
            "task_status": state["status"] if state else None,
            "blocked_count": state["blocked_count"] if state else None,
        }

    @app.post("/api/events/batch")
    def report_events(events: list[EventIn]) -> dict[str, Any]:
        results = db.add_events(events)
        affected = sorted({e.task_id for e in events})
        return {
            "results": [r.model_dump() for r in results],
            "task_status": {t: (db.get_task_state(t) or {}).get("status") for t in affected},
        }

    @app.get("/api/tasks")
    def list_tasks() -> dict[str, Any]:
        states = db.list_task_states()
        return {"tasks": states, "total": len(states)}

    @app.get("/api/tasks/{task_id}")
    def get_task(task_id: str) -> dict[str, Any]:
        state = db.get_task_state(task_id)
        if state is None:
            raise HTTPException(status_code=404, detail=f"任务不存在或尚无事件: {task_id}")
        return state

    @app.get("/api/tasks/{task_id}/timeline")
    def task_timeline(task_id: str) -> dict[str, Any]:
        state = db.get_task_state(task_id)
        if state is None:
            raise HTTPException(status_code=404, detail=f"任务不存在或尚无事件: {task_id}")
        return _timeline(db, task_id, state, None)

    @app.get("/api/tasks/{task_id}/events")
    def task_raw_events(task_id: str) -> dict[str, Any]:
        events = db.get_task_events(task_id)
        if not events:
            raise HTTPException(status_code=404, detail=f"任务不存在或尚无事件: {task_id}")
        return {"task_id": task_id, "events": events, "total": len(events)}

    @app.post("/api/branches", status_code=201)
    def create_branch(spec: BranchCreate) -> dict[str, Any]:
        try:
            branch = db.create_branch(
                task_id=spec.task_id,
                fork_event_key=spec.fork_event_key,
                replacement_type=spec.replacement.event_type,
                replacement_payload=spec.replacement.payload,
                replacement_time=(
                    spec.replacement.event_time.isoformat()
                    if spec.replacement.event_time
                    else None
                ),
                parent_branch_id=spec.parent_branch_id,
                label=spec.label,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        detail = db.get_branch(branch.branch_id)
        return detail

    @app.get("/api/branches")
    def list_branches(task_id: Optional[str] = None) -> dict[str, Any]:
        branches = db.list_branches(task_id)
        return {"branches": branches, "total": len(branches)}

    @app.get("/api/branches/{branch_id}")
    def get_branch(branch_id: str) -> dict[str, Any]:
        detail = db.get_branch(branch_id)
        if detail is None:
            raise HTTPException(status_code=404, detail=f"分支不存在: {branch_id}")
        return detail

    @app.get("/api/branches/{branch_id}/timeline")
    def branch_timeline(branch_id: str) -> dict[str, Any]:
        detail = db.get_branch(branch_id)
        if detail is None:
            raise HTTPException(status_code=404, detail=f"分支不存在: {branch_id}")
        return _timeline(db, detail["task_id"], detail["projection"], branch_id)

    @app.post("/api/admin/rebuild")
    def force_rebuild() -> dict[str, Any]:
        """手动触发从原始日志重建全部投影（演示崩溃恢复/状态再收敛）。"""
        db.rebuild_all()
        return {"status": "rebuilt", "counts": db.counts()}

    return app


app = create_app()
