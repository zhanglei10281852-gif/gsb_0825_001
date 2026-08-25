"""End-to-end tests: out-of-order & late completion, concurrent idempotency,
restart recovery, branch isolation, downstream recompute, nested branches."""

import threading
from concurrent.futures import ThreadPoolExecutor

import httpx
from fastapi.testclient import TestClient

from app.main import create_app

TASK = "task-x"


def ev(key, etype, step=None, deps=None, svc="svc-a", seq=None, t="00", output=None, task=TASK):
    if seq is None:
        seq = int(t)  # distinct seq per event by default: same svc+seq implies contradiction
    return {
        "task_id": task,
        "source_service": svc,
        "source_seq": seq,
        "event_time": f"2026-08-25T10:{t}:00Z",
        "event_type": etype,
        "step_id": step,
        "payload": {} if output is None else {"output": output},
        "idempotency_key": key,
        "causal_deps": deps or [],
    }


def standard_chain(s1_output="alpha", s2_output="beta"):
    """created -> s1 -> s2 -> done, every event causally chained."""
    return [
        ev("k-created", "TASK_CREATED", t="00"),
        ev("k-s1-started", "STEP_STARTED", "s1", ["k-created"], t="01"),
        ev("k-s1-done", "STEP_COMPLETED", "s1", ["k-s1-started"], t="02", output=s1_output),
        ev("k-s2-started", "STEP_STARTED", "s2", ["k-s1-done"], t="03"),
        ev("k-s2-done", "STEP_COMPLETED", "s2", ["k-s2-started"], t="04", output=s2_output),
        ev("k-task-done", "TASK_COMPLETED", deps=["k-s2-done"], t="05"),
    ]


def post(client, events):
    r = client.post("/events", json={"events": events})
    assert r.status_code == 200, r.text
    return r.json()


# ---------------------------------------------------------------------------
# 1. Out-of-order arrival, blocked events, late completion -> convergence
# ---------------------------------------------------------------------------

def test_out_of_order_then_late_event_converges(client):
    chain = standard_chain()
    shuffled = [chain[4], chain[2], chain[5], chain[0], chain[3]]  # k-created & s1-started withheld
    res = post(client, shuffled)

    state = client.get(f"/tasks/{TASK}/state").json()
    assert state["status"] == "CREATED"  # only k-created had its deps met
    blocked = client.get(f"/tasks/{TASK}/blocked").json()["blocked"]
    assert len(blocked) == 4
    reasons = {b["idempotency_key"]: b["reason"] for b in blocked}
    assert reasons["k-s1-done"] == "missing_dependency"  # k-s1-started never reported
    assert reasons["k-s2-started"] == "dependency_blocked"  # dep exists but blocked

    raw_before = client.get(f"/tasks/{TASK}/events").json()["events"]

    # The missing prerequisite arrives late.
    post(client, [chain[1]])
    state = client.get(f"/tasks/{TASK}/state").json()
    assert state["status"] == "COMPLETED"
    assert state["steps"]["s1"]["output"] == "alpha"
    assert state["steps"]["s2"]["output"] == "beta"
    assert client.get(f"/tasks/{TASK}/blocked").json()["blocked"] == []

    # Timeline is deterministically ordered by causal/logical order, not arrival order.
    timeline = client.get(f"/tasks/{TASK}/timeline").json()["timeline"]
    assert [e["idempotency_key"] for e in timeline] == [
        "k-created", "k-s1-started", "k-s1-done", "k-s2-started", "k-s2-done", "k-task-done",
    ]

    # History was not overwritten: raw log only grew by appending.
    raw_after = client.get(f"/tasks/{TASK}/events").json()["events"]
    assert [e["idempotency_key"] for e in raw_after] == [
        e["idempotency_key"] for e in raw_before
    ] + ["k-s1-started"]


# ---------------------------------------------------------------------------
# 2. Idempotency: retries and duplicates
# ---------------------------------------------------------------------------

def test_duplicate_ingest_is_idempotent(client):
    chain = standard_chain()
    r1 = post(client, chain)
    assert len(r1["accepted"]) == 6 and r1["duplicates"] == 0
    r2 = post(client, chain)  # full retry
    assert r2["accepted"] == [] and r2["duplicates"] == 6
    r3 = post(client, chain[:2])  # partial retry
    assert r3["duplicates"] == 2

    assert len(client.get(f"/tasks/{TASK}/events").json()["events"]) == 6
    assert client.get(f"/tasks/{TASK}/state").json()["status"] == "COMPLETED"


def test_same_key_different_content_is_rejected_and_reported(client):
    post(client, [ev("k-dup", "STEP_COMPLETED", "s1", output="v1")])
    r = post(client, [ev("k-dup", "STEP_COMPLETED", "s1", output="v2-tampered")])
    assert r["duplicates"] == 1 and r["rejected"] == ["k-dup"]

    conflicts = client.get(f"/tasks/{TASK}/conflicts").json()["conflicts"]
    assert any(c["kind"] == "idempotency_key_reuse" and c["idempotency_key"] == "k-dup" for c in conflicts)
    # The original immutable record is untouched.
    assert client.get(f"/tasks/{TASK}/state").json()["steps"]["s1"]["output"] == "v1"


# ---------------------------------------------------------------------------
# 3. Concurrency: many reporters hammering one server
# ---------------------------------------------------------------------------

def test_concurrent_ingest_no_duplicate_state(real_server):
    chain = standard_chain()
    batches = []
    # 8 threads: 4 resend the same chain, 4 report unique overlapping events.
    for i in range(4):
        batches.append(chain)
        batches.append(chain + [ev(f"k-extra-{i}", "STEP_COMPLETED", f"extra-{i}", ["k-task-done"], svc="svc-b", seq=10 + i)])

    def send(batch):
        return httpx.post(f"{real_server}/events", json={"events": batch}, timeout=30).json()

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(send, batches))

    total_sent = sum(len(b) for b in batches)
    total_accepted = sum(len(r["accepted"]) for r in results)
    total_duplicates = sum(r["duplicates"] for r in results)
    assert total_accepted == 10  # 6 chain + 4 unique extras, exactly once each
    assert total_duplicates == total_sent - 10  # every other copy deduped

    events = httpx.get(f"{real_server}/tasks/{TASK}/events").json()["events"]
    keys = [e["idempotency_key"] for e in events]
    assert len(keys) == len(set(keys)) == 10

    state = httpx.get(f"{real_server}/tasks/{TASK}/state").json()
    assert state["status"] == "COMPLETED"
    assert all(state["steps"][f"extra-{i}"]["status"] == "COMPLETED" for i in range(4))


# ---------------------------------------------------------------------------
# 4. Recovery: state survives a restart (derived from the immutable log)
# ---------------------------------------------------------------------------

def test_restart_recovers_identical_state(db_path):
    app1 = create_app(db_path)
    with TestClient(app1) as c1:
        post(c1, standard_chain())
        c1.post(f"/tasks/{TASK}/branches", json={
            "name": "b1", "replace_step_id": "s1",
            "replacement": {"output": "gamma"}, "idempotency_key": "br-1",
        })
        state_before = c1.get(f"/tasks/{TASK}/state").json()
        branch = c1.post(f"/tasks/{TASK}/branches", json={
            "name": "b1", "replace_step_id": "s1",
            "replacement": {"output": "gamma"}, "idempotency_key": "br-1",
        }).json()

    # "Restart": brand-new app instance over the same database file.
    app2 = create_app(db_path)
    with TestClient(app2) as c2:
        assert c2.get(f"/tasks/{TASK}/state").json() == state_before
        assert len(c2.get(f"/tasks/{TASK}/events").json()["events"]) == 6
        bstate = c2.get(f"/branches/{branch['id']}/state").json()
        assert bstate["steps"]["s1"]["output"] == "gamma"
        diff = c2.get(f"/branches/{branch['id']}/diff").json()["changes"]
        assert {c["path"] for c in diff} == {"steps.s1.output"}


# ---------------------------------------------------------------------------
# 5. Conflicts: same source+seq with different content
# ---------------------------------------------------------------------------

def test_source_sequence_conflict_is_deterministic(client):
    a = ev("key-a", "STEP_COMPLETED", "s1", output=100)
    b = ev("key-b", "STEP_COMPLETED", "s1", output=999)  # same svc+seq, different content
    post(client, [b, a])  # arrival order must not matter

    conflicts = client.get(f"/tasks/{TASK}/conflicts").json()["conflicts"]
    sc = [c for c in conflicts if c["kind"] == "source_sequence_conflict"]
    assert len(sc) == 1 and sc[0]["winner"] == "key-a" and sc[0]["discarded"] == ["key-b"]
    assert client.get(f"/tasks/{TASK}/state").json()["steps"]["s1"]["output"] == 100


# ---------------------------------------------------------------------------
# 6. Branches: isolation, downstream recompute, diff, nesting
# ---------------------------------------------------------------------------

def _seeded(client):
    post(client, standard_chain())


def test_branch_does_not_pollute_origin_or_siblings(client):
    _seeded(client)
    origin_state = client.get(f"/tasks/{TASK}/state").json()
    origin_raw = client.get(f"/tasks/{TASK}/events").json()["events"]

    b1 = client.post(f"/tasks/{TASK}/branches", json={
        "name": "cheaper", "replace_step_id": "s1",
        "replacement": {"output": "alpha-v2"}, "idempotency_key": "br-1",
    }).json()
    b2 = client.post(f"/tasks/{TASK}/branches", json={
        "name": "failing", "replace_step_id": "s2",
        "replacement": {"output": "beta-v2"}, "idempotency_key": "br-2",
    }).json()

    assert client.get(f"/branches/{b1['id']}/state").json()["steps"]["s1"]["output"] == "alpha-v2"
    assert client.get(f"/branches/{b2['id']}/state").json()["steps"]["s2"]["output"] == "beta-v2"
    # b2 did not inherit b1's override (siblings are independent).
    assert client.get(f"/branches/{b2['id']}/state").json()["steps"]["s1"]["output"] == "alpha"

    # Origin task view and raw log are byte-for-byte untouched.
    assert client.get(f"/tasks/{TASK}/state").json() == origin_state
    assert client.get(f"/tasks/{TASK}/events").json()["events"] == origin_raw


def test_branch_recomputes_downstream_and_diffs(client):
    _seeded(client)
    # Replace s1's result AND re-run downstream step s2 inside the branch.
    branch = client.post(f"/tasks/{TASK}/branches", json={
        "name": "rerun", "replace_step_id": "s1",
        "replacement": {"output": "alpha-v2"},
        "extra_events": [
            ev("k-s2-done-rerun", "STEP_COMPLETED", "s2", ["k-s2-started"],
               svc="replay-svc", seq=1, t="06", output="beta-recomputed")
        ],
        "idempotency_key": "br-rerun",
    }).json()

    state = client.get(f"/branches/{branch['id']}/state").json()
    assert state["steps"]["s1"]["output"] == "alpha-v2"
    assert state["steps"]["s2"]["output"] == "beta-recomputed"  # downstream recomputed
    assert state["status"] == "COMPLETED"

    diff = client.get(f"/branches/{branch['id']}/diff").json()
    assert diff["origin"] == {"type": "task", "id": TASK}
    changes = {c["path"]: (c["from"], c["to"]) for c in diff["changes"]}
    assert changes["steps.s1.output"] == ("alpha", "alpha-v2")
    assert changes["steps.s2.output"] == ("beta", "beta-recomputed")
    # Original task keeps the original downstream result.
    assert client.get(f"/tasks/{TASK}/state").json()["steps"]["s2"]["output"] == "beta"


def test_nested_branch_derivation(client):
    _seeded(client)
    b1 = client.post(f"/tasks/{TASK}/branches", json={
        "name": "level-1", "replace_step_id": "s1",
        "replacement": {"output": "v1"}, "idempotency_key": "br-l1",
    }).json()
    b2 = client.post(f"/branches/{b1['id']}/branches", json={
        "name": "level-2", "replace_step_id": "s2",
        "replacement": {"output": "v2"}, "idempotency_key": "br-l2",
    }).json()
    assert b2["parent_branch_id"] == b1["id"]

    s2 = client.get(f"/branches/{b2['id']}/state").json()
    assert s2["steps"]["s1"]["output"] == "v1"  # parent's override inherited
    assert s2["steps"]["s2"]["output"] == "v2"  # own override applied
    # Parent branch unchanged by its child.
    s1 = client.get(f"/branches/{b1['id']}/state").json()
    assert s1["steps"]["s2"]["output"] == "beta"

    diff = client.get(f"/branches/{b2['id']}/diff").json()
    assert diff["origin"] == {"type": "branch", "id": b1["id"]}
    assert {c["path"] for c in diff["changes"]} == {"steps.s2.output"}


def test_branch_creation_is_idempotent(client):
    _seeded(client)
    payload = {
        "name": "b", "replace_step_id": "s1",
        "replacement": {"output": "x"}, "idempotency_key": "br-idem",
    }
    first = client.post(f"/tasks/{TASK}/branches", json=payload).json()
    second = client.post(f"/tasks/{TASK}/branches", json=payload).json()
    assert second["id"] == first["id"]
    assert second["idempotent_replay"] is True
