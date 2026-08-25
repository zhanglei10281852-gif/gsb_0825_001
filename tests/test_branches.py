"""场景 4 & 5：假设回放分支隔离 + 下游状态重算。"""
from __future__ import annotations

from fastapi.testclient import TestClient

from .conftest import make_event, post_batch


def _seed_failed_charge(client: TestClient) -> None:
    post_batch(client, [
        make_event("f1", "TASK_STARTED", task="T-F", svc="orch", seq=1,
                   time="2026-08-25T10:00:00+00:00"),
        make_event("f2", "STEP_STARTED", task="T-F", svc="pay", seq=1, step="charge",
                   time="2026-08-25T10:00:05+00:00", deps=["f1"]),
        make_event("f3", "STEP_FAILED", task="T-F", svc="pay", seq=2, step="charge",
                   time="2026-08-25T10:00:10+00:00",
                   payload={"error": {"code": "CARD_DECLINED"}}, deps=["f2"]),
        make_event("f4", "TASK_FAILED", task="T-F", svc="orch", seq=2,
                   time="2026-08-25T10:00:15+00:00",
                   payload={"reason": "charge_failed"}, deps=["f3"]),
    ])


def _create_branch(client: TestClient, body: dict) -> dict:
    resp = client.post("/api/branches", json=body)
    assert resp.status_code == 201, resp.text
    return resp.json()


def test_branch_replaces_step_and_recomputes_downstream(client: TestClient):
    _seed_failed_charge(client)
    trunk = client.get("/api/tasks/T-F").json()
    assert trunk["status"] == "FAILED"
    assert trunk["steps"]["charge"]["status"] == "FAILED"

    b1 = _create_branch(client, {
        "task_id": "T-F",
        "fork_event_key": "f3",
        "replacement": {"event_type": "STEP_SUCCEEDED",
                        "payload": {"result": {"charged": 4200, "currency": "CNY"}}},
        "label": "charge-ok",
    })
    proj = b1["projection"]
    diff = b1["diff_vs_parent"]

    # 下游重算：扣款成功了，但 f4 仍声称任务失败 -> 矛盾被识别
    assert proj["steps"]["charge"]["status"] == "SUCCEEDED"
    assert proj["steps"]["charge"]["result"] == {"charged": 4200, "currency": "CNY"}
    assert proj["status"] == "FAILED"
    codes = {c["code"] for c in proj["contradictions"]}
    assert "TASK_STATUS_CONFLICT" in codes

    # 差异对比正确反映了假设的影响
    assert diff["steps_changed"]["charge"]["status"] == {"parent": "FAILED", "branch": "SUCCEEDED"}
    added = [(c[0], tuple(c[1])) for c in diff["contradictions_added"]]
    assert ("TASK_STATUS_CONFLICT", ("f4",)) in added

    # 分支时间线中 f3 是合成事件，且因果顺序不变
    tl = client.get(f"/api/branches/{b1['branch_id']}/timeline").json()
    entries = {e["event_key"]: e for e in tl["timeline"]}
    assert entries["f3"]["synthetic"] is True
    assert entries["f3"]["event_type"] == "STEP_SUCCEEDED"
    assert [e["event_key"] for e in tl["timeline"] if e["state"] == "applied"] == [
        "f1", "f2", "f3", "f4"
    ]


def test_branch_does_not_pollute_trunk_or_raw_events(client: TestClient):
    _seed_failed_charge(client)
    raw_before = client.get("/api/tasks/T-F/events").json()["total"]

    _create_branch(client, {
        "task_id": "T-F", "fork_event_key": "f3",
        "replacement": {"event_type": "STEP_SUCCEEDED", "payload": {"result": {"charged": 1}}},
    })

    trunk = client.get("/api/tasks/T-F").json()
    assert trunk["status"] == "FAILED"
    assert trunk["steps"]["charge"]["status"] == "FAILED"
    assert trunk["steps"]["charge"]["error"] == {"code": "CARD_DECLINED"}
    codes = {c["code"] for c in trunk["contradictions"]}
    assert "TASK_STATUS_CONFLICT" not in codes
    # 虚拟事件绝不进入原始日志
    assert client.get("/api/tasks/T-F/events").json()["total"] == raw_before == 4

    health = client.get("/health").json()["counts"]
    assert health["raw_events"] == 4
    assert health["branch_projections"] == 1


def test_nested_branches_and_sibling_isolation(client: TestClient):
    _seed_failed_charge(client)

    b1 = _create_branch(client, {
        "task_id": "T-F", "fork_event_key": "f3",
        "replacement": {"event_type": "STEP_SUCCEEDED", "payload": {"result": {"charged": 4200}}},
        "label": "charge-ok",
    })
    # 子分支：在 b1 基础上把任务终态也替换为成功
    b2 = _create_branch(client, {
        "task_id": "T-F", "fork_event_key": "f4",
        "parent_branch_id": b1["branch_id"],
        "replacement": {"event_type": "TASK_SUCCEEDED", "payload": {"result": "fulfilled"}},
        "label": "all-good",
    })
    # 兄弟分支：同样替换 f3，但结局不同
    b3 = _create_branch(client, {
        "task_id": "T-F", "fork_event_key": "f3",
        "replacement": {"event_type": "STEP_FAILED",
                        "payload": {"error": {"code": "TIMEOUT"}}},
        "label": "charge-timeout",
    })

    assert b2["projection"]["status"] == "SUCCEEDED"
    codes_b2 = {c["code"] for c in b2["projection"]["contradictions"]}
    assert "TASK_STATUS_CONFLICT" not in codes_b2
    diff_b2 = b2["diff_vs_parent"]
    assert diff_b2["task_status"] == {"parent": "FAILED", "branch": "SUCCEEDED"}
    resolved = [(c[0], tuple(c[1])) for c in diff_b2["contradictions_resolved"]]
    assert ("TASK_STATUS_CONFLICT", ("f4",)) in resolved

    # b1 不受子分支/兄弟分支影响
    b1_reloaded = client.get(f"/api/branches/{b1['branch_id']}").json()
    assert b1_reloaded["projection"]["status"] == "FAILED"
    assert b1_reloaded["projection"]["steps"]["charge"]["result"] == {"charged": 4200}

    # 兄弟分支保留自己的假设结局
    b3_proj = b3["projection"]
    assert b3_proj["steps"]["charge"]["error"] == {"code": "TIMEOUT"}
    assert b3_proj["steps"]["charge"]["status"] == "FAILED"

    # 主干依旧不变
    trunk = client.get("/api/tasks/T-F").json()
    assert trunk["status"] == "FAILED"
    assert trunk["steps"]["charge"]["error"] == {"code": "CARD_DECLINED"}

    branches = client.get("/api/branches", params={"task_id": "T-F"}).json()
    assert branches["total"] == 3


def test_branch_validation_rejects_bad_fork(client: TestClient):
    _seed_failed_charge(client)
    # 分叉点不存在
    r = client.post("/api/branches", json={
        "task_id": "T-F", "fork_event_key": "nope",
        "replacement": {"event_type": "STEP_SUCCEEDED"},
    })
    assert r.status_code == 400
    # 类型类别不匹配：步骤事件不能用任务级事件替换
    r = client.post("/api/branches", json={
        "task_id": "T-F", "fork_event_key": "f3",
        "replacement": {"event_type": "TASK_SUCCEEDED"},
    })
    assert r.status_code == 400
    # 父分支不存在
    r = client.post("/api/branches", json={
        "task_id": "T-F", "fork_event_key": "f3", "parent_branch_id": "br-nope",
        "replacement": {"event_type": "STEP_SUCCEEDED"},
    })
    assert r.status_code == 400


def test_branch_on_late_arriving_event_converges(client: TestClient):
    """分支建立时事件还被阻塞；前置迟到后，分支投影同样自动收敛。"""
    post_batch(client, [
        make_event("h1", "TASK_STARTED", task="T-H", svc="orch", seq=1),
        make_event("h3", "STEP_SUCCEEDED", task="T-H", svc="w", seq=2, step="s", deps=["h2"]),
    ])
    br = _create_branch(client, {
        "task_id": "T-H", "fork_event_key": "h3",
        "replacement": {"event_type": "STEP_FAILED", "payload": {"error": {"code": "E"}}},
    })
    assert br["projection"]["blocked_count"] == 1

    post_batch(client, [
        make_event("h2", "STEP_STARTED", task="T-H", svc="w", seq=1, step="s", deps=["h1"]),
    ])
    updated = client.get(f"/api/branches/{br['branch_id']}").json()
    assert updated["projection"]["blocked_count"] == 0
    assert updated["projection"]["steps"]["s"]["status"] == "FAILED"
    assert updated["projection"]["order"] == ["h1", "h2", "h3"]
