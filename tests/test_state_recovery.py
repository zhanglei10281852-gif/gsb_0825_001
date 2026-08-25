import json
import os
import subprocess
import sys
from pathlib import Path

from app import service, store
from app.db import write_transaction
from tests.conftest import make_event

TASK = "task-recovery"
MAIN = store.main_branch_id(TASK)
PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _seed():
    service.ingest_event(TASK, MAIN,
                          make_event("orch", 1, "TASK_STARTED", "r:start"))
    service.ingest_event(TASK, MAIN,
                          make_event("svc-a", 1, "STEP_STARTED", "r:a-start",
                                     payload={"step_id": "a"},
                                     deps=[{"source_service": "orch", "source_seq": 1}]))
    service.ingest_event(TASK, MAIN,
                          make_event("svc-a", 2, "STEP_COMPLETED", "r:a-done",
                                     payload={"step_id": "a", "result": 42},
                                     deps=[{"source_service": "svc-a", "source_seq": 1}]))
    service.ingest_event(TASK, MAIN,
                          make_event("orch", 2, "TASK_COMPLETED", "r:done",
                                     payload={"result": "ok"},
                                     deps=[{"source_service": "svc-a", "source_seq": 2}]))


def test_state_survives_process_restart(db_path):
    _seed()
    original = service.get_state(MAIN)
    assert original["task_status"] == "COMPLETED"
    a_step = next(s for s in original["steps"] if s["step_id"] == "a")
    assert a_step["result"] == 42

    checkpoint = {
        "event_count": len(store.list_branch_events(MAIN)),
        "task_status": original["task_status"],
        "step_result": a_step["result"],
    }

    script = (
        "import json, sys; "
        f"from app import service, store; "
        f"state = service.get_state('{MAIN}'); "
        "a = next(s for s in state['steps'] if s['step_id']=='a'); "
        "print(json.dumps({"
        f"'event_count': len(store.list_branch_events('{MAIN}')), "
        "'task_status': state['task_status'], "
        "'step_result': a['result']}))"
    )

    env = dict(os.environ)
    env["EVENT_REPLAY_DB"] = db_path
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    recovered = json.loads(proc.stdout.strip().splitlines()[-1])
    assert recovered == checkpoint


def test_idempotency_survives_restart(db_path):
    _seed()
    env = dict(os.environ)
    env["EVENT_REPLAY_DB"] = db_path
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    script = (
        "import json; "
        "from app import service; "
        "from app.models import EventIn, CausalDep; "
        "ev = EventIn(source_service='orch', source_seq=1, event_time='2026-01-01T00:00:00Z', "
        "event_type='TASK_STARTED', idempotency_key='r:start', causal_deps=[], payload={}); "
        f"r = service.ingest_event('{TASK}', '{MAIN}', ev); "
        "print(json.dumps({'status': r['status'], 'duplicate': r['duplicate']}))"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout.strip().splitlines()[-1])
    assert out["status"] == "DUPLICATE"
    assert out["duplicate"] is True


def test_failed_transaction_rolls_back_partial_writes(db_path):
    before = len(store.list_all_events(TASK))
    try:
        with write_transaction(db_path) as conn:
            conn.execute(
                "INSERT INTO branches (branch_id, task_id, parent_branch_id, fork_point_event_id, replaced_event_id, label, created_at) "
                "VALUES ('rollback-branch', ?, NULL, NULL, NULL, 'tmp', '2026-01-01T00:00:00Z')",
                (TASK,),
            )
            conn.execute(
                "INSERT INTO branches (branch_id, task_id, parent_branch_id, fork_point_event_id, replaced_event_id, label, created_at) "
                "VALUES ('rollback-branch', ?, NULL, NULL, NULL, 'tmp', '2026-01-01T00:00:00Z')",
                (TASK,),
            )
    except Exception:
        pass
    after = len(store.list_all_events(TASK))
    assert after == before
    assert store.get_branch("rollback-branch") is None


def test_branch_state_survives_restart(db_path):
    _seed()
    charge = next(e for e in store.list_branch_events(MAIN) if e["idempotency_key"] == "r:a-done")
    replacement = make_event("svc-a", 2, "STEP_FAILED", "ignored",
                             payload={"step_id": "a", "error": "boom"},
                             deps=[{"source_service": "svc-a", "source_seq": 1}])
    branch = service.create_branch(TASK, MAIN, charge["event_id"], replacement, label="recover-branch")
    branch_id = branch["branch_id"]

    env = dict(os.environ)
    env["EVENT_REPLAY_DB"] = db_path
    env["PYTHONPATH"] = str(PROJECT_ROOT)
    script = (
        "import json, sys; "
        f"from app import service; "
        "state = service.get_state('%s'); "
        "a = next(s for s in state['steps'] if s['step_id']=='a'); "
        "print(json.dumps({'branch_status': state['task_status'], 'step_status': a['status'], 'error': a['error']}))"
        % branch_id
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(PROJECT_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    out = json.loads(proc.stdout.strip().splitlines()[-1])
    assert out["step_status"] == "FAILED"
    assert out["error"] == "boom"
