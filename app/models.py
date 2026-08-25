"""API 与内部使用的数据模型。"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator

from .config import ALL_EVENT_TYPES


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class EventIn(BaseModel):
    """业务服务上报的一条任务执行事件。"""

    event_key: str = Field(..., description="幂等键：同一事件重复上报必须使用相同的键")
    task_id: str = Field(..., description="任务标识")
    source_service: str = Field(..., description="来源服务名")
    source_seq: int = Field(..., ge=0, description="来源服务内单调递增的序号")
    event_time: datetime = Field(..., description="事件发生时间（ISO-8601）")
    event_type: str = Field(..., description="事件类型")
    step_id: Optional[str] = Field(None, description="步骤标识（步骤类事件必填）")
    payload: dict[str, Any] = Field(default_factory=dict)
    deps: list[str] = Field(default_factory=list, description="因果依赖：本事件依赖的前置事件幂等键列表")

    @field_validator("event_type")
    @classmethod
    def _check_type(cls, v: str) -> str:
        if v not in ALL_EVENT_TYPES:
            raise ValueError(f"未知事件类型: {v}，允许: {sorted(ALL_EVENT_TYPES)}")
        return v

    @field_validator("step_id")
    @classmethod
    def _check_step(cls, v: Optional[str], info) -> Optional[str]:
        etype = info.data.get("event_type", "")
        if etype.startswith("STEP_") and not v:
            raise ValueError("步骤类事件必须提供 step_id")
        return v

    @field_validator("deps")
    @classmethod
    def _check_deps(cls, v: list[str]) -> list[str]:
        if len(v) != len(set(v)):
            raise ValueError("deps 存在重复项")
        return v


class EventRecord(EventIn):
    """落库后的事件（含接收时间与内容哈希）。"""

    content_hash: str
    received_at: str


class ReplacementIn(BaseModel):
    """分支中对某个步骤/任务事件的假设性替换。"""

    event_type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    event_time: Optional[datetime] = None

    @field_validator("event_type")
    @classmethod
    def _check_type(cls, v: str) -> str:
        if v not in ALL_EVENT_TYPES:
            raise ValueError(f"未知事件类型: {v}")
        return v


class BranchCreate(BaseModel):
    """创建假设回放分支。"""

    task_id: str
    fork_event_key: str = Field(..., description="要替换结果的执行步骤（事件幂等键）")
    replacement: ReplacementIn
    parent_branch_id: Optional[str] = Field(None, description="父分支；为空表示基于主干（原始执行）派生")
    label: Optional[str] = None


class IngestResult(BaseModel):
    event_key: str
    status: str = Field(..., description="accepted | deduped | conflict")
    detail: Optional[str] = None
