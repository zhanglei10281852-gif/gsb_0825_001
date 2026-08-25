"""Embedded SQLite storage layer. No external services required."""

from __future__ import annotations

import sqlite3

SCHEMA = """
-- Immutable raw event log. Rows are never updated or deleted.
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    source_service TEXT NOT NULL,
    source_seq INTEGER NOT NULL,
    event_time TEXT NOT NULL,
    event_type TEXT NOT NULL,
    step_id TEXT,
    payload TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    causal_deps TEXT NOT NULL DEFAULT '[]',
    received_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_task ON events(task_id, id);

-- Ingest attempts that reused an existing idempotency key with different
-- content. Kept separate so the raw log stays immutable and contradictions
-- remain queryable.
CREATE TABLE IF NOT EXISTS rejected_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    attempt TEXT NOT NULL,
    received_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rejected_task ON rejected_events(task_id, id);

-- What-if replay branches. Also immutable once created.
CREATE TABLE IF NOT EXISTS branches (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    parent_branch_id TEXT,
    name TEXT NOT NULL,
    replace_step_id TEXT NOT NULL,
    replacement TEXT NOT NULL,
    extra_events TEXT NOT NULL DEFAULT '[]',
    idempotency_key TEXT UNIQUE,
    created_at TEXT NOT NULL
);
"""


def connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.executescript(SCHEMA)
    return conn
