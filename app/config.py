"""全局配置：仅依赖本地 SQLite 文件，不依赖任何外部托管服务。"""
from __future__ import annotations

import os
from pathlib import Path

DEFAULT_DB_DIR = Path(__file__).resolve().parent.parent / "data"
DEFAULT_DB_PATH = DEFAULT_DB_DIR / "event_replay.db"


def db_path() -> str:
    """数据库文件路径，可通过环境变量 EVENT_REPLAY_DB 覆盖。"""
    return os.environ.get("EVENT_REPLAY_DB", str(DEFAULT_DB_PATH))


TASK_EVENT_TYPES = {"TASK_STARTED", "TASK_SUCCEEDED", "TASK_FAILED"}
STEP_EVENT_TYPES = {"STEP_STARTED", "STEP_SUCCEEDED", "STEP_FAILED"}
ALL_EVENT_TYPES = TASK_EVENT_TYPES | STEP_EVENT_TYPES

TASK_STATUS_PENDING = "PENDING"
TASK_STATUS_RUNNING = "RUNNING"
TASK_STATUS_SUCCEEDED = "SUCCEEDED"
TASK_STATUS_FAILED = "FAILED"

BRANCH_TRUNK = "trunk"
