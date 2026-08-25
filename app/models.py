"""API request/response schemas."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class EventIn(BaseModel):
    task_id: str
    source_service: str
    source_seq: int
    event_time: str  # ISO-8601, e.g. "2026-08-25T10:00:00Z"
    event_type: str  # TASK_CREATED | STEP_STARTED | STEP_COMPLETED | STEP_FAILED | TASK_COMPLETED | TASK_FAILED
    step_id: str | None = None
    payload: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str
    causal_deps: list[str] = Field(default_factory=list)  # idempotency keys of prerequisite events


class EventBatch(BaseModel):
    events: list[EventIn]


class BranchCreate(BaseModel):
    name: str
    replace_step_id: str
    # replacement for the step's terminal result, e.g. {"output": {...}, "event_time": "..."}
    replacement: dict[str, Any] = Field(default_factory=dict)
    # optional branch-local events used to re-complete downstream steps
    extra_events: list[EventIn] = Field(default_factory=list)
    idempotency_key: str
