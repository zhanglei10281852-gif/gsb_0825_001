"""pytest 公共夹具与事件构造助手。"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Optional

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.main import create_app  # noqa: E402


@pytest.fixture
def db_path(tmp_path) -> str:
    return str(tmp_path / "test_event_replay.db")


@pytest.fixture
def client(db_path) -> TestClient:
    app = create_app(db_path)
    with TestClient(app) as c:
        yield c


def make_event(
    key: str,
    etype: str = "STEP_SUCCEEDED",
    *,
    task: str = "T-1",
    svc: str = "svc-a",
    seq: int = 1,
    step: Optional[str] = None,
    time: Optional[str] = None,
    payload: Optional[dict[str, Any]] = None,
    deps: Optional[list[str]] = None,
) -> dict[str, Any]:
    """构造一条合法的上报事件。"""
    time = time or f"2026-08-25T10:00:{seq:02d}+00:00"
    d: dict[str, Any] = {
        "event_key": key,
        "task_id": task,
        "source_service": svc,
        "source_seq": seq,
        "event_time": time,
        "event_type": etype,
        "payload": payload or {},
        "deps": deps or [],
    }
    if step is not None:
        d["step_id"] = step
    elif etype.startswith("STEP_"):
        d["step_id"] = f"step-{key}"
    return d


def post(client: TestClient, event: dict[str, Any]) -> dict[str, Any]:
    resp = client.post("/api/events", json=event)
    assert resp.status_code == 200, resp.text
    return resp.json()


def post_batch(client: TestClient, events: list[dict[str, Any]]) -> dict[str, Any]:
    resp = client.post("/api/events/batch", json=events)
    assert resp.status_code == 200, resp.text
    return resp.json()


def state(client: TestClient, task: str = "T-1") -> dict[str, Any]:
    resp = client.get(f"/api/tasks/{task}")
    assert resp.status_code == 200, resp.text
    return resp.json()


def contradiction_codes(proj: dict[str, Any]) -> set[str]:
    return {c["code"] for c in proj["contradictions"]}
