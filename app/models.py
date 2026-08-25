from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class CausalDep(BaseModel):
    source_service: str
    source_seq: int


class EventIn(BaseModel):
    source_service: str
    source_seq: int
    event_time: str
    event_type: str
    idempotency_key: str
    causal_deps: List[CausalDep] = Field(default_factory=list)
    payload: Dict[str, Any] = Field(default_factory=dict)


class EventOut(BaseModel):
    event_id: str
    task_id: str
    source_service: str
    source_seq: int
    event_time: str
    event_type: str
    idempotency_key: str
    causal_deps: List[CausalDep] = Field(default_factory=list)
    payload: Dict[str, Any] = Field(default_factory=dict)
    origin_branch_id: str
    created_at: str


class IngestResult(BaseModel):
    status: str
    event_id: str
    duplicate: bool
    state: Dict[str, Any]


class BranchIn(BaseModel):
    parent_branch_id: str = "main"
    replaced_event_id: str
    replacement: EventIn
    label: Optional[str] = None


class BranchOut(BaseModel):
    branch_id: str
    task_id: str
    parent_branch_id: Optional[str]
    fork_point_event_id: Optional[str]
    replaced_event_id: Optional[str]
    label: str
    created_at: str


class ReplayEventIn(BaseModel):
    event_id: str


class TimelineEntry(BaseModel):
    order: int
    event_id: str
    event_type: str
    event_time: str
    source_service: str
    source_seq: int
    step_id: Optional[str] = None
    summary: str
    effects: Dict[str, Any] = Field(default_factory=dict)


class BlockedEvent(BaseModel):
    event_id: str
    event_type: str
    source_service: str
    source_seq: int
    reason: str
    missing_deps: List[CausalDep] = Field(default_factory=list)


class Contradiction(BaseModel):
    code: str
    message: str
    event_ids: List[str] = Field(default_factory=list)


class StepState(BaseModel):
    step_id: str
    step_name: Optional[str] = None
    status: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    result: Any = None
    error: Any = None
    source_event_ids: List[str] = Field(default_factory=list)


class TaskState(BaseModel):
    branch_id: str
    task_id: str
    task_status: str
    task_result: Any = None
    task_error: Any = None
    steps: List[StepState] = Field(default_factory=list)
    timeline: List[TimelineEntry] = Field(default_factory=list)
    blocked: List[BlockedEvent] = Field(default_factory=list)
    contradictions: List[Contradiction] = Field(default_factory=list)
    stats: Dict[str, int] = Field(default_factory=dict)
    fully_applied: bool = False


class DiffReport(BaseModel):
    base_branch_id: str
    target_branch_id: str
    task_status_changed: bool
    base_task_status: str
    target_task_status: str
    step_diffs: List[Dict[str, Any]] = Field(default_factory=list)
    events_only_in_base: List[str] = Field(default_factory=list)
    events_only_in_target: List[str] = Field(default_factory=list)
    divergence_event_id: Optional[str] = None
    summary: str
