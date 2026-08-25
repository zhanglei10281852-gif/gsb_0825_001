import json
import sqlite3
import threading
from contextlib import contextmanager

from . import config

_write_lock = threading.RLock()


def _connect(db_path=None):
    path = db_path or config.DB_PATH
    path_obj = __import__("pathlib").Path(path)
    path_obj.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, check_same_thread=False, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


@contextmanager
def get_conn(db_path=None):
    conn = _connect(db_path)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def write_transaction(db_path=None):
    with _write_lock:
        conn = _connect(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.OperationalError:
                pass
            raise
        finally:
            conn.close()


SCHEMA = """
CREATE TABLE IF NOT EXISTS branches (
    branch_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    parent_branch_id TEXT,
    fork_point_event_id TEXT,
    replaced_event_id TEXT,
    label TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    event_id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL,
    source_service TEXT NOT NULL,
    source_seq INTEGER NOT NULL,
    event_time TEXT NOT NULL,
    event_type TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload TEXT,
    origin_branch_id TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS branch_events (
    branch_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    inherited INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (branch_id, event_id),
    FOREIGN KEY (branch_id) REFERENCES branches(branch_id) ON DELETE CASCADE,
    FOREIGN KEY (event_id) REFERENCES events(event_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS event_deps (
    event_id TEXT NOT NULL,
    dep_source_service TEXT NOT NULL,
    dep_source_seq INTEGER NOT NULL,
    PRIMARY KEY (event_id, dep_source_service, dep_source_seq),
    FOREIGN KEY (event_id) REFERENCES events(event_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS branch_idempotency (
    branch_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    event_id TEXT NOT NULL,
    PRIMARY KEY (branch_id, idempotency_key),
    FOREIGN KEY (branch_id) REFERENCES branches(branch_id) ON DELETE CASCADE,
    FOREIGN KEY (event_id) REFERENCES events(event_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_events_task ON events(task_id);
CREATE INDEX IF NOT EXISTS idx_branch_events_event ON branch_events(event_id);
CREATE INDEX IF NOT EXISTS idx_event_deps_event ON event_deps(event_id);
"""


def init_db(db_path=None):
    with get_conn(db_path) as conn:
        conn.executescript(SCHEMA)


def row_to_event(row):
    if row is None:
        return None
    return {
        "event_id": row["event_id"],
        "task_id": row["task_id"],
        "source_service": row["source_service"],
        "source_seq": row["source_seq"],
        "event_time": row["event_time"],
        "event_type": row["event_type"],
        "idempotency_key": row["idempotency_key"],
        "payload": json.loads(row["payload"]) if row["payload"] else {},
        "origin_branch_id": row["origin_branch_id"],
        "created_at": row["created_at"],
    }
