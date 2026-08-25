from app import store

TASK = "task-api-diff"
MAIN = store.main_branch_id(TASK)


def _post_event(client, source_service, source_seq, event_type, idem, payload=None, deps=None, event_time=None):
    return client.post(
        f"/api/tasks/{TASK}/events",
        json={
            "source_service": source_service,
            "source_seq": source_seq,
            "event_time": event_time or "2026-01-01T00:00:00Z",
            "event_type": event_type,
            "idempotency_key": idem,
            "causal_deps": deps or [],
            "payload": payload or {},
        },
    )


def _seed_completed_task(client):
    _post_event(client, "orch", 1, "TASK_STARTED", "d:start")
    _post_event(client, "svc-a", 1, "STEP_STARTED", "d:a-start",
                payload={"step_id": "a", "step_name": "A"},
                deps=[{"source_service": "orch", "source_seq": 1}])
    _post_event(client, "svc-a", 2, "STEP_COMPLETED", "d:a-done",
                payload={"step_id": "a", "result": 10},
                deps=[{"source_service": "svc-a", "source_seq": 1}])
    _post_event(client, "svc-b", 1, "STEP_STARTED", "d:b-start",
                payload={"step_id": "b", "step_name": "B"},
                deps=[{"source_service": "svc-a", "source_seq": 2}])
    _post_event(client, "svc-b", 2, "STEP_COMPLETED", "d:b-done",
                payload={"step_id": "b", "result": 20},
                deps=[{"source_service": "svc-b", "source_seq": 1}])
    _post_event(client, "orch", 2, "TASK_COMPLETED", "d:done",
                payload={"result": "ok"},
                deps=[{"source_service": "svc-b", "source_seq": 2}])


def test_diff_accepts_main_alias(client):
    _seed_completed_task(client)

    events = client.get(f"/api/tasks/{TASK}/events").json()["events"]
    a_done = next(e for e in events if e["idempotency_key"] == "d:a-done")

    branch_resp = client.post(
        f"/api/tasks/{TASK}/branches",
        json={
            "parent_branch_id": "main",
            "replaced_event_id": a_done["event_id"],
            "label": "a-changed",
            "replacement": {
                "source_service": a_done["source_service"],
                "source_seq": a_done["source_seq"],
                "event_time": a_done["event_time"],
                "event_type": "STEP_COMPLETED",
                "idempotency_key": "replacement-key",
                "causal_deps": a_done["causal_deps"],
                "payload": {"step_id": "a", "result": 999},
            },
        },
    )
    assert branch_resp.status_code == 200, branch_resp.text
    branch_id = branch_resp.json()["branch_id"]

    replay = client.post(f"/api/branches/{branch_id}/auto-replay")
    assert replay.status_code == 200
    assert len(replay.json()["replayed"]) >= 1

    diff_alias = client.get(
        f"/api/branches/{branch_id}/diff", params={"other_branch_id": "main"}
    )
    assert diff_alias.status_code == 200, diff_alias.text
    body = diff_alias.json()
    assert body["base_branch_id"] == MAIN
    assert body["target_branch_id"] == branch_id
    step_diff = next(d for d in body["step_diffs"] if d["step_id"] == "a")
    assert step_diff["changes"]["result"]["base"] == 10
    assert step_diff["changes"]["result"]["target"] == 999
    assert len(body["events_only_in_base"]) == 1
    assert len(body["events_only_in_target"]) == 1

    diff_full = client.get(
        f"/api/branches/{branch_id}/diff", params={"other_branch_id": MAIN}
    )
    assert diff_full.status_code == 200
    assert diff_full.json()["summary"] == body["summary"]


def test_diff_unknown_branch_returns_404(client):
    _seed_completed_task(client)
    events = client.get(f"/api/tasks/{TASK}/events").json()["events"]
    a_done = next(e for e in events if e["idempotency_key"] == "d:a-done")
    branch_resp = client.post(
        f"/api/tasks/{TASK}/branches",
        json={
            "parent_branch_id": "main",
            "replaced_event_id": a_done["event_id"],
            "label": "x",
            "replacement": {
                "source_service": a_done["source_service"],
                "source_seq": a_done["source_seq"],
                "event_time": a_done["event_time"],
                "event_type": "STEP_COMPLETED",
                "idempotency_key": "replacement-key",
                "causal_deps": a_done["causal_deps"],
                "payload": {"step_id": "a", "result": 1},
            },
        },
    )
    branch_id = branch_resp.json()["branch_id"]

    missing = client.get(
        f"/api/branches/{branch_id}/diff", params={"other_branch_id": "does-not-exist"}
    )
    assert missing.status_code == 404


def test_branch_listing_uses_internal_id_but_label_main(client):
    _seed_completed_task(client)
    branches = client.get(f"/api/tasks/{TASK}/branches").json()
    main_branch = next(b for b in branches if b["label"] == "main")
    assert main_branch["branch_id"] == MAIN
