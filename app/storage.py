"""SQLite 存储层。

表设计：
- raw_events       原始事件日志，只追加、不修改、不删除（事件溯源的真相源）
- branches         假设回放分支定义（虚拟替换事件，独立于原始日志）
- task_projections 任务物化状态（可由 raw_events 随时完整重建）
- branch_projections 分支物化状态与差异（可由 raw_events + branches 重建）

并发与崩溃安全：
- event_key 为主键，INSERT OR IGNORE 保证重复上报不产生重复行；
- 进程内写锁串行化“写入 + 投影重建”，投影结果随事务提交；
- 服务重启时执行 rebuild_all()，从不可变日志确定性重放全部状态，
  即使上次在写入中途崩溃，也不会出现重复状态或分支损坏。
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .branching import Branch, diff_projections, effective_events, project_branch
from .config import db_path
from .models import EventIn, IngestResult
from .projection import Event, project

_WRITE_LOCK = threading.Lock()

SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_events (
    event_key      TEXT PRIMARY KEY,
    task_id        TEXT NOT NULL,
    source_service TEXT NOT NULL,
    source_seq     INTEGER NOT NULL,
    event_time     TEXT NOT NULL,
    event_type     TEXT NOT NULL,
    step_id        TEXT,
    payload_json   TEXT NOT NULL DEFAULT '{}',
    deps_json      TEXT NOT NULL DEFAULT '[]',
    content_hash   TEXT NOT NULL,
    received_at    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_task ON raw_events(task_id);

CREATE TABLE IF NOT EXISTS branches (
    branch_id        TEXT PRIMARY KEY,
    task_id          TEXT NOT NULL,
    parent_branch_id TEXT,
    fork_event_key   TEXT NOT NULL,
    replacement_json TEXT NOT NULL,
    label            TEXT,
    created_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_branches_task ON branches(task_id);

CREATE TABLE IF NOT EXISTS task_projections (
    task_id            TEXT PRIMARY KEY,
    status             TEXT NOT NULL,
    projection_json    TEXT NOT NULL,
    version            INTEGER NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS branch_projections (
    branch_id       TEXT PRIMARY KEY,
    task_id         TEXT NOT NULL,
    projection_json TEXT NOT NULL,
    diff_json       TEXT NOT NULL,
    version         INTEGER NOT NULL,
    updated_at      TEXT NOT NULL
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def content_hash(e: EventIn) -> str:
    basis = [
        e.task_id,
        e.source_service,
        e.source_seq,
        e.event_time.isoformat(),
        e.event_type,
        e.step_id,
        e.payload,
        sorted(e.deps),
    ]
    blob = json.dumps(basis, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def row_to_event(row: sqlite3.Row) -> Event:
    return Event(
        event_key=row["event_key"],
        task_id=row["task_id"],
        source_service=row["source_service"],
        source_seq=row["source_seq"],
        event_time=row["event_time"],
        event_type=row["event_type"],
        step_id=row["step_id"],
        payload=json.loads(row["payload_json"]),
        deps=json.loads(row["deps_json"]),
    )


def row_to_branch(row: sqlite3.Row) -> Branch:
    repl = json.loads(row["replacement_json"])
    return Branch(
        branch_id=row["branch_id"],
        task_id=row["task_id"],
        parent_branch_id=row["parent_branch_id"],
        fork_event_key=row["fork_event_key"],
        replacement_type=repl["event_type"],
        replacement_payload=repl.get("payload", {}),
        replacement_time=repl.get("event_time"),
        label=row["label"],
        created_at=row["created_at"],
    )


class Database:
    def __init__(self, path: Optional[str] = None):
        self.path = path or db_path()
        parent = Path(self.path).parent
        parent.mkdir(parents=True, exist_ok=True)
        self.init_schema()

    def connect(self) -> sqlite3.Connection:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
        except sqlite3.OperationalError:
            # 某些受限/虚拟文件系统不支持 WAL 的共享内存文件，回退到普通回滚日志
            conn.execute("PRAGMA journal_mode=DELETE;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def init_schema(self) -> None:
        conn = self.connect()
        try:
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    # ------------------------------------------------------------------ 写入

    def add_events(self, events: list[EventIn]) -> list[IngestResult]:
        """幂等上报事件。返回每条事件的处理结果（accepted/deduped/conflict）。"""
        results: list[IngestResult] = []
        with _WRITE_LOCK:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                for e in events:
                    h = content_hash(e)
                    existing = conn.execute(
                        "SELECT content_hash FROM raw_events WHERE event_key = ?",
                        (e.event_key,),
                    ).fetchone()
                    if existing is not None:
                        if existing["content_hash"] == h:
                            results.append(
                                IngestResult(event_key=e.event_key, status="deduped")
                            )
                        else:
                            results.append(
                                IngestResult(
                                    event_key=e.event_key,
                                    status="conflict",
                                    detail="相同幂等键但事件内容不同，原始记录不可变，已拒绝",
                                )
                            )
                        continue
                    conn.execute(
                        """INSERT INTO raw_events
                           (event_key, task_id, source_service, source_seq, event_time,
                            event_type, step_id, payload_json, deps_json, content_hash, received_at)
                           VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            e.event_key,
                            e.task_id,
                            e.source_service,
                            e.source_seq,
                            e.event_time.isoformat(),
                            e.event_type,
                            e.step_id,
                            json.dumps(e.payload, ensure_ascii=False),
                            json.dumps(e.deps, ensure_ascii=False),
                            h,
                            _now(),
                        ),
                    )
                    results.append(IngestResult(event_key=e.event_key, status="accepted"))
                self._rebuild_locked(conn)
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()
        return results

    def create_branch(
        self,
        task_id: str,
        fork_event_key: str,
        replacement_type: str,
        replacement_payload: dict[str, Any],
        replacement_time: Optional[str],
        parent_branch_id: Optional[str],
        label: Optional[str],
    ) -> Branch:
        """创建假设回放分支（含校验），并立即重算分支投影。"""
        with _WRITE_LOCK:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                branches = {
                    r["branch_id"]: row_to_branch(r)
                    for r in conn.execute("SELECT * FROM branches")
                }
                trunk_rows = conn.execute(
                    "SELECT * FROM raw_events WHERE task_id = ? ORDER BY received_at",
                    (task_id,),
                ).fetchall()
                trunk_events = [row_to_event(r) for r in trunk_rows]

                parent: Optional[Branch] = None
                if parent_branch_id:
                    parent = branches.get(parent_branch_id)
                    if parent is None:
                        raise ValueError(f"父分支不存在: {parent_branch_id}")
                    if parent.task_id != task_id:
                        raise ValueError("父分支属于其他任务")

                base_stream = effective_events(trunk_events, parent, branches)
                fork = next(
                    (e for e in base_stream if e.event_key == fork_event_key), None
                )
                if fork is None:
                    raise ValueError(
                        f"分叉点事件 {fork_event_key} 在父分支事件流中不存在"
                    )
                if fork.step_id is not None and not replacement_type.startswith("STEP_"):
                    raise ValueError("步骤事件只能被步骤类事件替换")
                if fork.step_id is None and not replacement_type.startswith("TASK_"):
                    raise ValueError("任务级事件只能被任务类事件替换")

                branch_id = "br-" + hashlib.sha1(
                    f"{task_id}|{parent_branch_id or 'trunk'}|{fork_event_key}|{replacement_type}|{_now()}".encode()
                ).hexdigest()[:12]
                replacement = {
                    "event_type": replacement_type,
                    "payload": replacement_payload,
                }
                if replacement_time:
                    replacement["event_time"] = replacement_time
                conn.execute(
                    """INSERT INTO branches
                       (branch_id, task_id, parent_branch_id, fork_event_key,
                        replacement_json, label, created_at)
                       VALUES (?,?,?,?,?,?,?)""",
                    (
                        branch_id,
                        task_id,
                        parent_branch_id,
                        fork_event_key,
                        json.dumps(replacement, ensure_ascii=False),
                        label,
                        _now(),
                    ),
                )
                self._rebuild_locked(conn)
                conn.execute("COMMIT")
                return Branch(
                    branch_id=branch_id,
                    task_id=task_id,
                    parent_branch_id=parent_branch_id,
                    fork_event_key=fork_event_key,
                    replacement_type=replacement_type,
                    replacement_payload=replacement_payload,
                    replacement_time=replacement_time,
                    label=label,
                )
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    # ------------------------------------------------------------------ 重建

    def rebuild_all(self) -> None:
        """从原始事件日志 + 分支定义确定性重建全部物化状态（启动/恢复时调用）。"""
        with _WRITE_LOCK:
            conn = self.connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                self._rebuild_locked(conn)
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            finally:
                conn.close()

    def _rebuild_locked(self, conn: sqlite3.Connection) -> None:
        rows = conn.execute("SELECT * FROM raw_events ORDER BY received_at").fetchall()
        all_events = [row_to_event(r) for r in rows]
        all_task_keys = {e.event_key: e.task_id for e in all_events}

        by_task: dict[str, list[Event]] = {}
        for e in all_events:
            by_task.setdefault(e.task_id, []).append(e)

        conn.execute("DELETE FROM task_projections")
        for task_id, events in by_task.items():
            proj = project(events, all_task_keys=all_task_keys, task_id=task_id)
            conn.execute(
                """INSERT INTO task_projections (task_id, status, projection_json, version, updated_at)
                   VALUES (?,?,?,?,?)""",
                (task_id, proj["status"], json.dumps(proj, ensure_ascii=False), 1, _now()),
            )

        branch_rows = conn.execute("SELECT * FROM branches ORDER BY created_at").fetchall()
        branches = {r["branch_id"]: row_to_branch(r) for r in branch_rows}

        memo: dict[str, dict[str, Any]] = {}

        def project_of(b: Branch) -> dict[str, Any]:
            if b.branch_id in memo:
                return memo[b.branch_id]
            trunk = by_task.get(b.task_id, [])
            proj = project_branch(trunk, b, branches, all_task_keys=all_task_keys)
            memo[b.branch_id] = proj
            return proj

        conn.execute("DELETE FROM branch_projections")
        for b in branches.values():
            proj = project_of(b)
            if b.parent_branch_id:
                parent_proj = project_of(branches[b.parent_branch_id])
            else:
                parent_proj = project(
                    by_task.get(b.task_id, []),
                    all_task_keys=all_task_keys,
                    task_id=b.task_id,
                )
            diff = diff_projections(parent_proj, proj, b.fork_event_key)
            conn.execute(
                """INSERT INTO branch_projections
                   (branch_id, task_id, projection_json, diff_json, version, updated_at)
                   VALUES (?,?,?,?,?,?)""",
                (
                    b.branch_id,
                    b.task_id,
                    json.dumps(proj, ensure_ascii=False),
                    json.dumps(diff, ensure_ascii=False),
                    1,
                    _now(),
                ),
            )

    # ------------------------------------------------------------------ 查询

    def list_task_states(self) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            rows = conn.execute(
                "SELECT task_id, status, projection_json FROM task_projections ORDER BY task_id"
            ).fetchall()
            return [
                {"task_id": r["task_id"], "status": r["status"],
                 **json.loads(r["projection_json"])}
                for r in rows
            ]
        finally:
            conn.close()

    def get_task_state(self, task_id: str) -> Optional[dict[str, Any]]:
        conn = self.connect()
        try:
            r = conn.execute(
                "SELECT projection_json FROM task_projections WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            return json.loads(r["projection_json"]) if r else None
        finally:
            conn.close()

    def get_task_events(self, task_id: str) -> list[dict[str, Any]]:
        """返回不可变原始事件（按接收顺序）。"""
        conn = self.connect()
        try:
            rows = conn.execute(
                "SELECT * FROM raw_events WHERE task_id = ? ORDER BY received_at",
                (task_id,),
            ).fetchall()
            return [
                {
                    "event_key": r["event_key"],
                    "task_id": r["task_id"],
                    "source_service": r["source_service"],
                    "source_seq": r["source_seq"],
                    "event_time": r["event_time"],
                    "event_type": r["event_type"],
                    "step_id": r["step_id"],
                    "payload": json.loads(r["payload_json"]),
                    "deps": json.loads(r["deps_json"]),
                    "received_at": r["received_at"],
                }
                for r in rows
            ]
        finally:
            conn.close()

    def list_branches(self, task_id: Optional[str] = None) -> list[dict[str, Any]]:
        conn = self.connect()
        try:
            if task_id:
                rows = conn.execute(
                    "SELECT * FROM branches WHERE task_id = ? ORDER BY created_at",
                    (task_id,),
                ).fetchall()
            else:
                rows = conn.execute("SELECT * FROM branches ORDER BY created_at").fetchall()
            out = []
            for r in rows:
                b = row_to_branch(r)
                pr = conn.execute(
                    "SELECT projection_json, diff_json FROM branch_projections WHERE branch_id = ?",
                    (b.branch_id,),
                ).fetchone()
                out.append(
                    {
                        "branch_id": b.branch_id,
                        "task_id": b.task_id,
                        "parent_branch_id": b.parent_branch_id,
                        "fork_event_key": b.fork_event_key,
                        "label": b.label,
                        "created_at": b.created_at,
                        "replacement": {
                            "event_type": b.replacement_type,
                            "payload": b.replacement_payload,
                            "event_time": b.replacement_time,
                        },
                        "projection": json.loads(pr["projection_json"]) if pr else None,
                        "diff_vs_parent": json.loads(pr["diff_json"]) if pr else None,
                    }
                )
            return out
        finally:
            conn.close()

    def get_branch(self, branch_id: str) -> Optional[dict[str, Any]]:
        for b in self.list_branches():
            if b["branch_id"] == branch_id:
                return b
        return None

    def counts(self) -> dict[str, int]:
        conn = self.connect()
        try:
            return {
                "raw_events": conn.execute("SELECT COUNT(*) c FROM raw_events").fetchone()["c"],
                "branches": conn.execute("SELECT COUNT(*) c FROM branches").fetchone()["c"],
                "task_projections": conn.execute(
                    "SELECT COUNT(*) c FROM task_projections"
                ).fetchone()["c"],
                "branch_projections": conn.execute(
                    "SELECT COUNT(*) c FROM branch_projections"
                ).fetchone()["c"],
            }
        finally:
            conn.close()
