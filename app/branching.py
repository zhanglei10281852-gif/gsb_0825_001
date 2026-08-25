"""假设回放分支。

分支 = 在父分支（或主干）的事件流上，把某个执行步骤的事件替换为一个
**虚拟事件**（不同的结局/载荷），然后重放整条因果链，重算下游状态。

隔离保证：
- 虚拟事件只存在于分支定义中，绝不写入 raw_events 原始日志；
- 分支事件流在内存中按需构造，主干投影只读原始事件；
- 分支可以继续派生子分支，子分支的替换不影响父分支或兄弟分支。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .projection import Event, project


@dataclass
class Branch:
    branch_id: str
    task_id: str
    parent_branch_id: Optional[str]
    fork_event_key: str
    replacement_type: str
    replacement_payload: dict[str, Any]
    replacement_time: Optional[str]
    label: Optional[str]
    created_at: str = ""

    def replacement_event(self, fork: Event) -> Event:
        """基于被替换事件构造虚拟事件：继承键、步骤、依赖、来源，只改结局。"""
        if fork.step_id is not None and not self.replacement_type.startswith("STEP_"):
            raise ValueError("步骤事件只能被步骤类事件替换")
        if fork.step_id is None and not self.replacement_type.startswith("TASK_"):
            raise ValueError("任务级事件只能被任务类事件替换")
        return Event(
            event_key=fork.event_key,  # 保留原键，下游因果边不断裂
            task_id=fork.task_id,
            source_service=fork.source_service,
            source_seq=fork.source_seq,
            event_time=self.replacement_time or fork.event_time,
            event_type=self.replacement_type,
            step_id=fork.step_id,
            payload=dict(self.replacement_payload),
            deps=list(fork.deps),
            synthetic=True,
            branch_id=self.branch_id,
        )


def effective_events(
    trunk_events: list[Event],
    branch: Optional[Branch],
    branches_by_id: dict[str, Branch],
) -> list[Event]:
    """构造分支的有效事件流（递归解析父分支）。"""
    if branch is None:
        return list(trunk_events)

    parent: Optional[Branch] = None
    if branch.parent_branch_id:
        parent = branches_by_id.get(branch.parent_branch_id)
        if parent is None:
            raise ValueError(f"父分支不存在: {branch.parent_branch_id}")
    base = effective_events(trunk_events, parent, branches_by_id)

    fork = next((e for e in base if e.event_key == branch.fork_event_key), None)
    if fork is None:
        raise ValueError(
            f"分支 {branch.branch_id} 的分叉点事件 {branch.fork_event_key} 在父分支事件流中不存在"
        )
    repl = branch.replacement_event(fork)
    return [repl if e.event_key == branch.fork_event_key else e for e in base]


def project_branch(
    trunk_events: list[Event],
    branch: Branch,
    branches_by_id: dict[str, Branch],
    all_task_keys: Optional[dict[str, str]] = None,
) -> dict[str, Any]:
    stream = effective_events(trunk_events, branch, branches_by_id)
    proj = project(stream, all_task_keys=all_task_keys, task_id=branch.task_id)
    proj["branch_id"] = branch.branch_id
    proj["synthetic_keys"] = sorted(
        {e.event_key for e in stream if e.synthetic and e.branch_id == branch.branch_id}
    )
    return proj


def _contradiction_id(c: dict[str, Any]) -> tuple:
    return c["code"], tuple(c["event_keys"])


def diff_projections(
    parent_proj: dict[str, Any],
    branch_proj: dict[str, Any],
    fork_event_key: str,
) -> dict[str, Any]:
    """比较父分支投影与当前分支投影，输出结构化差异。"""
    diff: dict[str, Any] = {"fork_event_key": fork_event_key}

    if parent_proj.get("status") != branch_proj.get("status"):
        diff["task_status"] = {
            "parent": parent_proj.get("status"),
            "branch": branch_proj.get("status"),
        }

    step_changes: dict[str, Any] = {}
    all_steps = set(parent_proj.get("steps", {})) | set(branch_proj.get("steps", {}))
    for sid in sorted(all_steps):
        ps = parent_proj.get("steps", {}).get(sid)
        bs = branch_proj.get("steps", {}).get(sid)
        changes: dict[str, Any] = {}
        for field_name in ("status", "result", "error", "ended_at"):
            pv = ps.get(field_name) if ps else None
            bv = bs.get(field_name) if bs else None
            if pv != bv:
                changes[field_name] = {"parent": pv, "branch": bv}
        if changes:
            step_changes[sid] = changes
    diff["steps_changed"] = step_changes

    parent_blocked = {b["event_key"]: b for b in parent_proj.get("blocked", [])}
    branch_blocked = {b["event_key"]: b for b in branch_proj.get("blocked", [])}
    diff["blockers_added"] = sorted(set(branch_blocked) - set(parent_blocked))
    diff["blockers_resolved"] = sorted(set(parent_blocked) - set(branch_blocked))

    parent_c = {_contradiction_id(c) for c in parent_proj.get("contradictions", [])}
    branch_c = {_contradiction_id(c) for c in branch_proj.get("contradictions", [])}
    diff["contradictions_added"] = sorted(branch_c - parent_c)
    diff["contradictions_resolved"] = sorted(parent_c - branch_c)

    if parent_proj.get("order") != branch_proj.get("order"):
        diff["order"] = {
            "parent": parent_proj.get("order"),
            "branch": branch_proj.get("order"),
        }

    diff["has_difference"] = any(
        k in diff
        for k in (
            "task_status",
            "steps_changed",
            "blockers_added",
            "blockers_resolved",
            "contradictions_added",
            "contradictions_resolved",
            "order",
        )
    ) and (
        "task_status" in diff
        or bool(step_changes)
        or diff["blockers_added"]
        or diff["blockers_resolved"]
        or diff["contradictions_added"]
        or diff["contradictions_resolved"]
        or "order" in diff
    )
    return diff
