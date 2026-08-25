"""场景 3：服务意外中止后重启的状态恢复。

原始事件日志是唯一真相源，物化投影随时可重建；
模拟“写入中途崩溃导致投影表丢失/残缺”，重启后必须得到完全一致的状态，
且不产生重复事件、重复任务状态或损坏分支。
"""
from __future__ import annotations

import json
import sqlite3

from fastapi.testclient import TestClient

from .conftest import make_event, post, post_batch

from app.main import create_app


def _seed(client: TestClient) -> tuple[dict, list[dict]]:
    events = [
        make_event("r1", "TASK_STARTED", task="T-R", svc="orch", seq=1,
                   time="2026-08-25T10:00:00+00:00"),
        make_event("r2", "STEP_STARTED", task="T-R", svc="w", seq=1, step="s1",
                   time="2026-08-25T10:00:05+00:00", deps=["r1"]),
        make_event("r3", "STEP_FAILED", task="T-R", svc="w", seq=2, step="s1",
                   time="2026-08-25T10:00:10+00:00",
                   payload={"error": {"code": "BOOM"}}, deps=["r2"]),
        make_event("r4", "TASK_FAILED", task="T-R", svc="orch", seq=2,
                   time="2026-08-25T10:00:15+00:00", deps=["r3"]),
        # 一条尚未补齐前置的事件，阻塞状态也必须恢复
        make_event("r9", "STEP_SUCCEEDED", task="T-R", svc="w", seq=9, step="s2",
                   time="2026-08-25T10:00:20+00:00", deps=["r8"]),
    ]
    post_batch(client, events)

    br = client.post("/api/branches", json={
        "task_id": "T-R",
        "fork_event_key": "r3",
        "replacement": {"event_type": "STEP_SUCCEEDED", "payload": {"result": {"ok": True}}},
        "label": "hypo",
    })
    assert br.status_code == 201, br.text
    branch = br.json()

    task_state = client.get("/api/tasks/T-R").json()
    branches = client.get("/api/branches").json()["branches"]
    return task_state, branches


def test_restart_rebuilds_identical_state(db_path):
    app1 = create_app(db_path)
    with TestClient(app1) as c1:
        task_before, branches_before = _seed(c1)
        counts_before = c1.get("/health").json()["counts"]

    # 模拟崩溃：直接删除/破坏物化投影表（原始日志完好）
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM task_projections")
    conn.execute("DELETE FROM branch_projections")
    conn.execute("INSERT INTO task_projections (task_id, status, projection_json, version, updated_at)"
                 " VALUES ('T-R', 'GARBAGE', '{}', 99, 'x')")
    conn.commit()
    conn.close()

    # 重启：新 app 实例在同一数据库文件上启动，lifespan 触发全量重建
    app2 = create_app(db_path)
    with TestClient(app2) as c2:
        task_after = c2.get("/api/tasks/T-R").json()
        branches_after = c2.get("/api/branches").json()["branches"]
        counts_after = c2.get("/health").json()["counts"]

    assert task_after == task_before
    assert json.dumps(branches_after, sort_keys=True) == json.dumps(branches_before, sort_keys=True)
    assert counts_after == counts_before
    # 关键语义不变
    assert task_after["status"] == "FAILED"
    assert task_after["blocked_count"] == 1
    assert task_after["blocked"][0]["event_key"] == "r9"
    assert branches_after[0]["projection"]["steps"]["s1"]["status"] == "SUCCEEDED"


def test_rebuild_is_idempotent_and_duplicate_free(client: TestClient):
    post(client, make_event("i1", "TASK_STARTED", task="T-I", svc="orch", seq=1))
    post(client, make_event("i2", "STEP_STARTED", task="T-I", svc="w", seq=1,
                           step="s", deps=["i1"]))
    before = client.get("/api/tasks/T-I").json()
    counts_before = client.get("/health").json()["counts"]

    for _ in range(3):
        resp = client.post("/api/admin/rebuild")
        assert resp.status_code == 200

    after = client.get("/api/tasks/T-I").json()
    counts_after = client.get("/health").json()["counts"]
    assert after == before
    assert counts_after == counts_before
    assert counts_after["raw_events"] == 2
    assert counts_after["task_projections"] == 1


def test_replay_after_recovery_converges(db_path):
    """恢复后继续上报迟到事件，仍能正常收敛（分支投影同步更新）。"""
    app1 = create_app(db_path)
    with TestClient(app1) as c1:
        post(c1, make_event("g1", "TASK_STARTED", task="T-G", svc="orch", seq=1))
        # g3 先到，缺前置 g2
        post(c1, make_event("g3", "STEP_SUCCEEDED", task="T-G", svc="w", seq=2,
                           step="s", deps=["g2"]))
        br = c1.post("/api/branches", json={
            "task_id": "T-G", "fork_event_key": "g3",
            "replacement": {"event_type": "STEP_FAILED", "payload": {"error": {"code": "X"}}},
        }).json()
        branch_id = br["branch_id"]

    with TestClient(create_app(db_path)) as c2:
        # 重启后分支仍在且仍指向被阻塞的 g3
        b = c2.get(f"/api/branches/{branch_id}").json()
        assert b["projection"]["blocked_count"] == 1
        # 迟到前置到达（该任务没有任务级终态事件，收敛后为 RUNNING）
        post(c2, make_event("g2", "STEP_STARTED", task="T-G", svc="w", seq=1,
                           step="s", deps=["g1"]))
        s = c2.get("/api/tasks/T-G").json()
        assert s["status"] == "RUNNING"
        assert s["blocked_count"] == 0
        assert s["steps"]["s"]["status"] == "SUCCEEDED"
        b2 = c2.get(f"/api/branches/{branch_id}").json()
        # 分支里 g3 被替换为失败结局 -> 步骤状态随之下沉为 FAILED
        assert b2["projection"]["blocked_count"] == 0
        assert b2["projection"]["steps"]["s"]["status"] == "FAILED"
        assert b2["projection"]["order"] == ["g1", "g2", "g3"]
