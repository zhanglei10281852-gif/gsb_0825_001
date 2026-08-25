from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from . import config, models, service, store
from .db import init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(
    title="Distributed Task Event Replay Service",
    description=(
        "Immutable event log with causal state reconstruction, blocking/contradiction "
        "explanations, and isolated hypothetical replay branches."
    ),
    version="1.0.0",
    lifespan=lifespan,
)


@app.exception_handler(service.ServiceError)
def service_error_handler(request: Request, exc: service.ServiceError):
    return JSONResponse(status_code=exc.status_code, content={"detail": exc.message})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/tasks")
def list_tasks():
    return {"tasks": store.list_tasks()}


@app.post("/api/tasks/{task_id}/events", response_model=models.IngestResult)
def report_event(task_id: str, event: models.EventIn):
    return service.ingest_event(task_id, config.MAIN_BRANCH, event)


@app.get("/api/tasks/{task_id}/events")
def list_task_events(task_id: str):
    return {"events": store.list_all_events(task_id)}


@app.get("/api/tasks/{task_id}/state", response_model=models.TaskState)
def task_state(task_id: str, branch_id: str = config.MAIN_BRANCH):
    bid = store.main_branch_id(task_id) if branch_id == config.MAIN_BRANCH else branch_id
    return service.get_state(bid)


@app.get("/api/tasks/{task_id}/timeline")
def task_timeline(task_id: str, branch_id: str = config.MAIN_BRANCH):
    bid = store.main_branch_id(task_id) if branch_id == config.MAIN_BRANCH else branch_id
    state = service.get_state(bid)
    return {
        "branch_id": branch_id,
        "task_id": task_id,
        "timeline": state["timeline"],
        "blocked": state["blocked"],
        "contradictions": state["contradictions"],
        "stats": state["stats"],
        "fully_applied": state["fully_applied"],
    }


@app.get("/api/tasks/{task_id}/branches", response_model=list[models.BranchOut])
def list_task_branches(task_id: str):
    return store.list_branches(task_id)


@app.post("/api/tasks/{task_id}/branches", response_model=models.BranchOut)
def create_branch(task_id: str, body: models.BranchIn):
    result = service.create_branch(
        task_id=task_id,
        parent_branch_id=body.parent_branch_id,
        replaced_event_id=body.replaced_event_id,
        replacement=body.replacement,
        label=body.label,
    )
    return store.get_branch(result["branch_id"])


@app.post("/api/branches/{branch_id}/events", response_model=models.IngestResult)
def report_branch_event(branch_id: str, event: models.EventIn):
    branch = store.get_branch(branch_id)
    if not branch:
        raise HTTPException(status_code=404, detail=f"Branch {branch_id} not found")
    return service.ingest_event(branch["task_id"], branch_id, event)


@app.get("/api/branches/{branch_id}", response_model=models.BranchOut)
def get_branch(branch_id: str):
    branch = store.get_branch(branch_id)
    if not branch:
        raise HTTPException(status_code=404, detail=f"Branch {branch_id} not found")
    return branch


@app.get("/api/branches/{branch_id}/events")
def list_branch_events(branch_id: str):
    return {"events": store.list_branch_events(branch_id)}


@app.get("/api/branches/{branch_id}/state", response_model=models.TaskState)
def branch_state(branch_id: str):
    return service.get_state(branch_id)


@app.get("/api/branches/{branch_id}/timeline")
def branch_timeline(branch_id: str):
    state = service.get_state(branch_id)
    return {
        "branch_id": branch_id,
        "task_id": state["task_id"],
        "timeline": state["timeline"],
        "blocked": state["blocked"],
        "contradictions": state["contradictions"],
        "stats": state["stats"],
        "fully_applied": state["fully_applied"],
    }


@app.post("/api/branches/{branch_id}/replay")
def replay_event(branch_id: str, body: models.ReplayEventIn):
    return service.replay_event(branch_id, body.event_id)


@app.post("/api/branches/{branch_id}/auto-replay")
def auto_replay(branch_id: str):
    return service.auto_replay_downstream(branch_id)


@app.get("/api/branches/{branch_id}/diff", response_model=models.DiffReport)
def diff_branch(branch_id: str, other_branch_id: str):
    target = store.get_branch(branch_id)
    if not target:
        raise HTTPException(status_code=404, detail=f"Branch {branch_id} not found")
    base_id = service.resolve_branch_alias(target["task_id"], other_branch_id)
    return service.diff_branches(base_id, branch_id)
