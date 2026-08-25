"""纯函数式状态投影引擎。

输入：某任务的一组事件（原始事件或含分支虚拟事件）。
输出：可解释的任务状态——因果顺序、步骤状态、阻塞原因、矛盾事件。

特性：
- 事件按因果依赖（deps）做确定性拓扑排序，乱序/重复到达不影响结果；
- 缺少前置事件的事件进入 blocked，前置事件迟到后重放即可自动收敛；
- 检测序号冲突、步骤结局冲突、任务双重终态、因果环等矛盾；
- 整个函数无副作用，可随时用原始事件日志完整重建状态。
"""
from __future__ import annotations

import heapq
from dataclasses import dataclass, field
from typing import Any, Optional

from .config import (
    TASK_STATUS_FAILED,
    TASK_STATUS_PENDING,
    TASK_STATUS_RUNNING,
    TASK_STATUS_SUCCEEDED,
)

STEP_PENDING = "PENDING"
STEP_RUNNING = "RUNNING"
STEP_SUCCEEDED = "SUCCEEDED"
STEP_FAILED = "FAILED"


@dataclass
class Event:
    event_key: str
    task_id: str
    source_service: str
    source_seq: int
    event_time: str
    event_type: str
    step_id: Optional[str] = None
    payload: dict[str, Any] = field(default_factory=dict)
    deps: list[str] = field(default_factory=list)
    synthetic: bool = False
    branch_id: Optional[str] = None

    def sort_key(self) -> tuple:
        return (self.event_time, self.source_service, self.source_seq, self.event_key)


def _contradiction(code: str, message: str, event_keys: list[str]) -> dict[str, Any]:
    return {"code": code, "message": message, "event_keys": sorted(set(event_keys))}


def _detect_cycles(events: list[Event], by_key: dict[str, Event]) -> set[str]:
    """返回参与因果环的事件键集合（DFS 三色标记）。"""
    WHITE, GRAY, BLACK = 0, 1, 2
    color = {e.event_key: WHITE for e in events}
    cyclic: set[str] = set()

    def visit(node: str, stack: list[str]) -> None:
        color[node] = GRAY
        stack.append(node)
        for dep in by_key[node].deps:
            if dep not in by_key:
                continue
            if color[dep] == GRAY:
                idx = stack.index(dep)
                cyclic.update(stack[idx:])
            elif color[dep] == WHITE:
                visit(dep, stack)
        stack.pop()
        color[node] = BLACK

    for e in events:
        if color[e.event_key] == WHITE:
            visit(e.event_key, [])
    return cyclic


def _topo_order(applied: list[Event], by_key: dict[str, Event]) -> list[Event]:
    """对可应用事件做确定性拓扑排序（Kahn + 堆，平局按 event_time/来源/序号）。"""
    applied_keys = {e.event_key for e in applied}
    indegree: dict[str, int] = {}
    dependents: dict[str, list[str]] = {e.event_key: [] for e in applied}
    for e in applied:
        n = sum(1 for d in e.deps if d in applied_keys)
        indegree[e.event_key] = n
        for d in e.deps:
            if d in applied_keys:
                dependents[d].append(e.event_key)

    heap: list[tuple] = []
    for e in applied:
        if indegree[e.event_key] == 0:
            heapq.heappush(heap, (e.sort_key(), e.event_key))

    ordered: list[Event] = []
    while heap:
        _, key = heapq.heappop(heap)
        ordered.append(by_key[key])
        for dep_key in dependents[key]:
            indegree[dep_key] -= 1
            if indegree[dep_key] == 0:
                heapq.heappush(heap, (by_key[dep_key].sort_key(), dep_key))
    return ordered


def project(
    events: list[Event],
    all_task_keys: Optional[dict[str, str]] = None,
    task_id: Optional[str] = None,
) -> dict[str, Any]:
    """把一组事件重放为任务状态。

    all_task_keys: 全局 event_key -> task_id 映射，用于识别跨任务依赖。
    """
    all_task_keys = all_task_keys or {}
    by_key = {e.event_key: e for e in events}
    if task_id is None and events:
        task_id = events[0].task_id

    contradictions: list[dict[str, Any]] = []

    # ---- 1. 来源序号冲突：同一 (服务, 序号) 出现不同幂等键 -------------------
    seq_map: dict[tuple[str, int], list[str]] = {}
    for e in events:
        seq_map.setdefault((e.source_service, e.source_seq), []).append(e.event_key)
    for (svc, seq), keys in seq_map.items():
        if len(set(keys)) > 1:
            contradictions.append(
                _contradiction(
                    "SEQ_CONFLICT",
                    f"来源服务 {svc} 的序号 {seq} 对应多个不同事件: {sorted(set(keys))}",
                    keys,
                )
            )

    # ---- 2. 依赖解析：缺失 / 跨任务 --------------------------------------
    missing_deps: dict[str, list[str]] = {e.event_key: [] for e in events}
    cross_task: dict[str, list[str]] = {e.event_key: [] for e in events}
    for e in events:
        for dep in e.deps:
            if dep in by_key:
                continue
            if dep in all_task_keys and all_task_keys[dep] != e.task_id:
                cross_task[e.event_key].append(dep)
                contradictions.append(
                    _contradiction(
                        "CROSS_TASK_DEP",
                        f"事件 {e.event_key} 依赖了其他任务的事件 {dep}",
                        [e.event_key, dep],
                    )
                )
            else:
                missing_deps[e.event_key].append(dep)

    # ---- 3. 因果环 -------------------------------------------------------
    cyclic = _detect_cycles(events, by_key)
    if cyclic:
        contradictions.append(
            _contradiction(
                "CAUSAL_CYCLE",
                f"检测到因果依赖环，环上事件无法确定先后: {sorted(cyclic)}",
                list(cyclic),
            )
        )

    # ---- 4. 阻塞传播（不动点）：缺依赖 / 依赖被阻塞 / 依赖在环上 -------------
    blocked: set[str] = set(cyclic)
    changed = True
    while changed:
        changed = False
        for e in events:
            k = e.event_key
            if k in blocked:
                continue
            if missing_deps[k] or cross_task[k]:
                blocked.add(k)
                changed = True
                continue
            if any(d in by_key and d in blocked for d in e.deps):
                blocked.add(k)
                changed = True

    # ---- 5. 拓扑排序可应用事件 --------------------------------------------
    applied = [e for e in events if e.event_key not in blocked]
    ordered = _topo_order(applied, by_key)

    # ---- 6. 状态机重放 ----------------------------------------------------
    steps: dict[str, dict[str, Any]] = {}
    task_status = TASK_STATUS_PENDING
    task_started = False
    task_terminal_key: Optional[str] = None
    task_terminal_outcome: Optional[str] = None

    def get_step(step_id: str) -> dict[str, Any]:
        return steps.setdefault(
            step_id,
            {
                "step_id": step_id,
                "status": STEP_PENDING,
                "started_at": None,
                "ended_at": None,
                "result": None,
                "error": None,
                "events": [],
            },
        )

    for e in ordered:
        etype = e.event_type

        if etype == "TASK_STARTED":
            if task_started:
                contradictions.append(
                    _contradiction(
                        "TASK_STARTED_TWICE",
                        f"任务重复启动: {e.event_key}",
                        [e.event_key],
                    )
                )
            task_started = True
            if task_status == TASK_STATUS_PENDING:
                task_status = TASK_STATUS_RUNNING

        elif etype == "STEP_STARTED":
            s = get_step(e.step_id)
            s["events"].append(e.event_key)
            if s["status"] in (STEP_SUCCEEDED, STEP_FAILED):
                contradictions.append(
                    _contradiction(
                        "STEP_ALREADY_TERMINAL",
                        f"步骤 {e.step_id} 已结束后又收到 STARTED: {e.event_key}",
                        s["events"],
                    )
                )
            else:
                s["status"] = STEP_RUNNING
                s["started_at"] = e.event_time
            if task_terminal_key:
                contradictions.append(
                    _contradiction(
                        "TASK_EVENT_AFTER_TERMINAL",
                        f"任务已于 {task_terminal_key} 终态，之后又出现步骤事件 {e.event_key}",
                        [task_terminal_key, e.event_key],
                    )
                )

        elif etype in ("STEP_SUCCEEDED", "STEP_FAILED"):
            outcome = STEP_SUCCEEDED if etype == "STEP_SUCCEEDED" else STEP_FAILED
            s = get_step(e.step_id)
            s["events"].append(e.event_key)
            if s["status"] == STEP_PENDING:
                contradictions.append(
                    _contradiction(
                        "STEP_NEVER_STARTED",
                        f"步骤 {e.step_id} 未开始就收到终态事件 {e.event_key}",
                        [e.event_key],
                    )
                )
            if s["status"] in (STEP_SUCCEEDED, STEP_FAILED):
                contradictions.append(
                    _contradiction(
                        "STEP_ALREADY_TERMINAL",
                        f"步骤 {e.step_id} 重复终态: {e.event_key}",
                        s["events"],
                    )
                )
                if s["status"] != outcome:
                    contradictions.append(
                        _contradiction(
                            "STEP_OUTCOME_CONFLICT",
                            f"步骤 {e.step_id} 同时存在成功与失败结局: {s['events']}",
                            s["events"],
                        )
                    )
            else:
                s["status"] = outcome
                s["ended_at"] = e.event_time
                if outcome == STEP_SUCCEEDED:
                    s["result"] = e.payload.get("result", e.payload)
                else:
                    s["error"] = e.payload.get("error", e.payload)
            if task_terminal_key:
                contradictions.append(
                    _contradiction(
                        "TASK_EVENT_AFTER_TERMINAL",
                        f"任务已于 {task_terminal_key} 终态，之后又出现步骤事件 {e.event_key}",
                        [task_terminal_key, e.event_key],
                    )
                )

        elif etype in ("TASK_SUCCEEDED", "TASK_FAILED"):
            outcome = TASK_STATUS_SUCCEEDED if etype == "TASK_SUCCEEDED" else TASK_STATUS_FAILED
            failed_steps = [sid for sid, s in steps.items() if s["status"] == STEP_FAILED]
            known_steps = [sid for sid, s in steps.items() if s["status"] != STEP_PENDING]
            if task_terminal_key is not None:
                contradictions.append(
                    _contradiction(
                        "TASK_DUAL_TERMINAL",
                        f"任务同时存在成功与失败终态: {task_terminal_key}, {e.event_key}",
                        [task_terminal_key, e.event_key],
                    )
                )
            if outcome == TASK_STATUS_SUCCEEDED and failed_steps:
                contradictions.append(
                    _contradiction(
                        "TASK_STATUS_CONFLICT",
                        f"任务标记成功，但存在失败步骤 {failed_steps}: {e.event_key}",
                        [e.event_key] + [k for sid in failed_steps for k in steps[sid]["events"]],
                    )
                )
            if outcome == TASK_STATUS_FAILED and known_steps and not failed_steps:
                contradictions.append(
                    _contradiction(
                        "TASK_STATUS_CONFLICT",
                        f"任务标记失败，但没有任何失败步骤: {e.event_key}",
                        [e.event_key],
                    )
                )
            if task_terminal_key is None:
                task_terminal_key = e.event_key
                task_terminal_outcome = outcome
                task_status = outcome

    # ---- 7. 阻塞原因汇总 --------------------------------------------------
    blockers: list[dict[str, Any]] = []
    for e in sorted(events, key=lambda x: x.sort_key()):
        k = e.event_key
        if k not in blocked:
            continue
        blocked_deps = sorted(d for d in e.deps if d in by_key and d in blocked)
        blockers.append(
            {
                "event_key": k,
                "event_type": e.event_type,
                "step_id": e.step_id,
                "source_service": e.source_service,
                "source_seq": e.source_seq,
                "missing_deps": sorted(missing_deps[k]),
                "cross_task_deps": sorted(cross_task[k]),
                "blocked_deps": blocked_deps,
                "in_cycle": k in cyclic,
                "reason": _blocker_reason(missing_deps[k], cross_task[k], blocked_deps, k in cyclic),
            }
        )

    return {
        "task_id": task_id,
        "status": task_status,
        "task_started": task_started,
        "terminal_event": task_terminal_key,
        "steps": {sid: steps[sid] for sid in sorted(steps)},
        "order": [e.event_key for e in ordered],
        "blocked": blockers,
        "contradictions": contradictions,
        "event_count": len(events),
        "applied_count": len(ordered),
        "blocked_count": len(blocked),
    }


def _blocker_reason(
    missing: list[str], cross: list[str], blocked_deps: list[str], in_cycle: bool
) -> str:
    parts: list[str] = []
    if missing:
        parts.append(f"等待尚未到达的前置事件 {missing}")
    if cross:
        parts.append(f"依赖了其他任务的事件 {cross}")
    if blocked_deps:
        parts.append(f"前置事件 {blocked_deps} 仍被阻塞")
    if in_cycle:
        parts.append("事件处于因果依赖环中")
    return "；".join(parts) or "未知阻塞"
