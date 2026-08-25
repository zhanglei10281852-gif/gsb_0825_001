"""场景 1：事件乱序、延迟到达、前置缺失 -> 阻塞 -> 迟到补全 -> 自动收敛。"""
from __future__ import annotations

from fastapi.testclient import TestClient

from .conftest import contradiction_codes, make_event, post, post_batch, state


def _chain(task: str = "T-1") -> list[dict]:
    return [
        make_event("a", "TASK_STARTED", task=task, svc="orch", seq=1, time="2026-08-25T10:00:00+00:00"),
        make_event("b", "STEP_STARTED", task=task, svc="worker", seq=1, step="s1",
                   time="2026-08-25T10:00:05+00:00", deps=["a"]),
        make_event("c", "STEP_SUCCEEDED", task=task, svc="worker", seq=2, step="s1",
                   time="2026-08-25T10:00:10+00:00", payload={"result": {"ok": True}}, deps=["b"]),
        make_event("d", "TASK_SUCCEEDED", task=task, svc="orch", seq=2,
                   time="2026-08-25T10:00:15+00:00", deps=["c"]),
    ]


def test_missing_prerequisites_block_then_converge(client: TestClient):
    # 先到的是下游事件 c / d，前置 b / a 尚未到达
    post(client, make_event("c", "STEP_SUCCEEDED", svc="worker", seq=2, step="s1",
                           time="2026-08-25T10:00:10+00:00",
                           payload={"result": {"ok": True}}, deps=["b"]))
    post(client, make_event("d", "TASK_SUCCEEDED", svc="orch", seq=2,
                           time="2026-08-25T10:00:15+00:00", deps=["c"]))

    s = state(client)
    assert s["status"] == "PENDING"
    assert s["applied_count"] == 0
    assert s["blocked_count"] == 2
    blockers = {b["event_key"]: b for b in s["blocked"]}
    assert blockers["c"]["missing_deps"] == ["b"]
    assert blockers["d"]["blocked_deps"] == ["c"]
    assert "等待尚未到达" in blockers["c"]["reason"]

    # 迟到的前置事件到达（仍然乱序：a 先于 b）
    post(client, make_event("a", "TASK_STARTED", svc="orch", seq=1,
                           time="2026-08-25T10:00:00+00:00"))
    s = state(client)
    assert s["blocked_count"] == 2  # b 仍缺失，c/d 继续阻塞
    post(client, make_event("b", "STEP_STARTED", svc="worker", seq=1, step="s1",
                           time="2026-08-25T10:00:05+00:00", deps=["a"]))

    # 自动收敛：不修改任何历史数据，仅重放投影
    s = state(client)
    assert s["status"] == "SUCCEEDED"
    assert s["blocked_count"] == 0
    assert s["applied_count"] == 4
    # 因果顺序由依赖关系决定，与接收顺序无关
    assert s["order"] == ["a", "b", "c", "d"]
    assert s["steps"]["s1"]["status"] == "SUCCEEDED"
    assert s["steps"]["s1"]["result"] == {"ok": True}


def test_timeline_reflects_causal_order(client: TestClient):
    events = _chain()
    shuffled = [events[2], events[0], events[3], events[1]]  # c, a, d, b
    post_batch(client, shuffled)

    resp = client.get("/api/tasks/T-1/timeline")
    assert resp.status_code == 200
    timeline = resp.json()["timeline"]
    applied = [e["event_key"] for e in timeline if e["state"] == "applied"]
    assert applied == ["a", "b", "c", "d"]
    assert all(e["state"] == "applied" for e in timeline)


def test_raw_events_are_immutable_and_append_only(client: TestClient):
    post(client, make_event("a", "TASK_STARTED", svc="orch", seq=1))
    post(client, make_event("c", "STEP_SUCCEEDED", svc="worker", seq=2, step="s1", deps=["b"]))
    events_before = client.get("/api/tasks/T-1/events").json()["events"]
    assert [e["event_key"] for e in events_before] == ["a", "c"]

    # 迟到补全后，原始事件仍按接收顺序保留（没有覆盖/重写）
    post(client, make_event("b", "STEP_STARTED", svc="worker", seq=1, step="s1", deps=["a"]))
    events_after = client.get("/api/tasks/T-1/events").json()["events"]
    assert [e["event_key"] for e in events_after] == ["a", "c", "b"]
    assert state(client)["order"] == ["a", "b", "c"]


def test_contradictions_are_detected(client: TestClient):
    # 任务成功与失败终态并存 + 失败终态但没有失败步骤
    post(client, make_event("x1", "TASK_STARTED", task="T-X", svc="orch", seq=1))
    post(client, make_event("x2", "TASK_SUCCEEDED", task="T-X", svc="orch", seq=2, deps=["x1"]))
    post(client, make_event("x3", "TASK_FAILED", task="T-X", svc="orch", seq=3, deps=["x1"]))
    # 终态之后又出现步骤事件
    post(client, make_event("x4", "STEP_STARTED", task="T-X", svc="janitor", seq=1,
                           step="cleanup", deps=["x2"]))
    # 同一来源序号对应两个不同事件（序号冲突）
    post(client, make_event("y1", "STEP_STARTED", task="T-X", svc="pay", seq=9,
                           step="charge", deps=["x1"]))
    post(client, make_event("y2", "STEP_STARTED", task="T-X", svc="pay", seq=9,
                           step="charge2", deps=["x1"]))
    # 步骤未开始就成功
    post(client, make_event("z1", "STEP_SUCCEEDED", task="T-X", svc="audit", seq=1,
                           step="audit", deps=["x1"]))

    s = state(client, "T-X")
    codes = contradiction_codes(s)
    assert "TASK_DUAL_TERMINAL" in codes
    assert "TASK_STATUS_CONFLICT" in codes
    assert "TASK_EVENT_AFTER_TERMINAL" in codes
    assert "SEQ_CONFLICT" in codes
    assert "STEP_NEVER_STARTED" in codes
    # 矛盾事件在时间线接口中同样可解释
    tl = client.get("/api/tasks/T-X/timeline").json()
    assert len(tl["contradictions"]) >= 5


def test_causal_cycle_is_contradiction_and_blocks_dependents(client: TestClient):
    post(client, make_event("p1", "TASK_STARTED", task="T-C", svc="orch", seq=1))
    post(client, make_event("p2", "STEP_STARTED", task="T-C", svc="w", seq=1, step="s", deps=["p1", "p4"]))
    post(client, make_event("p3", "STEP_SUCCEEDED", task="T-C", svc="w", seq=2, step="s", deps=["p2"]))
    post(client, make_event("p4", "STEP_STARTED", task="T-C", svc="w", seq=3, step="s2", deps=["p3"]))

    s = state(client, "T-C")
    codes = contradiction_codes(s)
    assert "CAUSAL_CYCLE" in codes
    blocked = {b["event_key"] for b in s["blocked"]}
    assert {"p2", "p3", "p4"} <= blocked
    assert s["order"] == ["p1"]
