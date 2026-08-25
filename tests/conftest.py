import pytest
from fastapi.testclient import TestClient

from app import config
from app.db import init_db
from app.main import app
from app.models import CausalDep, EventIn


@pytest.fixture(autouse=True)
def db_path(tmp_path, monkeypatch):
    path = tmp_path / "test_event_replay.db"
    monkeypatch.setattr(config, "DB_PATH", str(path))
    init_db()
    return str(path)


@pytest.fixture
def client(db_path):
    with TestClient(app) as c:
        yield c


def make_event(
    source_service,
    source_seq,
    event_type,
    idempotency_key,
    payload=None,
    deps=None,
    event_time=None,
):
    return EventIn(
        source_service=source_service,
        source_seq=source_seq,
        event_time=event_time or "2026-01-01T00:00:00Z",
        event_type=event_type,
        idempotency_key=idempotency_key,
        payload=payload or {},
        causal_deps=[CausalDep(**d) for d in (deps or [])],
    )
