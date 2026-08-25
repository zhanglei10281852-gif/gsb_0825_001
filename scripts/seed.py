"""加载示例数据并演示：乱序到达 -> 阻塞 -> 迟到补全 -> 收敛 -> 假设回放分支。

用法：
    python scripts/seed.py            # 写入默认数据库 ./data/event_replay.db（重复运行幂等）
    python scripts/seed.py --reset    # 先删除数据库文件再写入
    python scripts/seed.py --db PATH  # 指定数据库文件
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.models import EventIn  # noqa: E402
from app.storage import Database  # noqa: E402


def load_sample() -> dict:
    path = Path(__file__).resolve().parent.parent / "sample_data" / "sample_events.json"
    return json.loads(path.read_text(encoding="utf-8"))


def print_state(db: Database, task_id: str, title: str) -> None:
    state = db.get_task_state(task_id)
    print(f"\n=== {title}: {task_id} ===")
    print(f"状态: {state['status']}，事件 {state['event_count']} 条，"
          f"已应用 {state['applied_count']}，阻塞 {state['blocked_count']}，"
          f"矛盾 {len(state['contradictions'])}")
    print(f"因果顺序: {state['order']}")
    for b in state["blocked"]:
        print(f"  [阻塞] {b['event_key']}({b['event_type']}): {b['reason']}")
    for c in state["contradictions"]:
        print(f"  [矛盾] {c['code']}: {c['message']}")
    for sid, s in state["steps"].items():
        extra = s.get("result") or s.get("error") or ""
        print(f"  步骤 {sid}: {s['status']} {extra}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--reset", action="store_true", help="写入前删除已有数据库文件")
    parser.add_argument("--db", default=None, help="数据库文件路径")
    args = parser.parse_args()

    sample = load_sample()
    events = {e["event_key"]: EventIn(**e) for e in sample["events"]}

    db = Database(args.db) if args.db else Database()
    if args.reset:
        Path(db.path).unlink(missing_ok=True)
        for suffix in ("-wal", "-shm"):
            Path(str(db.path) + suffix).unlink(missing_ok=True)
        db = Database(args.db) if args.db else Database()

    phase1 = sample["delivery"]["phase1"]
    phase2 = sample["delivery"]["phase2"]

    print("########## 第一批：乱序 / 重复 / 延迟到达 ##########")
    batch = [events[k] for k in phase1["order-1001"]] + [events[k] for k in phase1["order-1002"]]
    results = db.add_events(batch)
    for r in results:
        print(f"  上报 {r.event_key}: {r.status}{(' - ' + r.detail) if r.detail else ''}")
    print_state(db, "order-1001", "第一批后（应阻塞等待前置事件）")
    print_state(db, "order-1002", "第一批后（应报告矛盾事件）")

    print("\n########## 第二批：迟到的前置事件到达 ##########")
    batch2 = [events[k] for k in phase2["order-1001"]] + [events[k] for k in phase2["order-1002"]]
    if batch2:
        for r in db.add_events(batch2):
            print(f"  上报 {r.event_key}: {r.status}")
    print_state(db, "order-1001", "第二批后（应收敛到 FAILED）")

    print("\n########## 假设回放分支 ##########")
    label_to_id: dict[str, str] = {}
    for spec in sample["branches"]:
        parent_id = label_to_id.get(spec.get("parent_branch_label", "")) if spec.get("parent_branch_label") else None
        branch = db.create_branch(
            task_id=spec["task_id"],
            fork_event_key=spec["fork_event_key"],
            replacement_type=spec["replacement"]["event_type"],
            replacement_payload=spec["replacement"].get("payload", {}),
            replacement_time=None,
            parent_branch_id=parent_id,
            label=spec["label"],
        )
        label_to_id[spec["label"]] = branch.branch_id
        detail = db.get_branch(branch.branch_id)
        proj = detail["projection"]
        diff = detail["diff_vs_parent"]
        print(f"\n分支 {spec['label']} ({branch.branch_id})，父分支: {parent_id or 'trunk'}")
        print(f"  分支状态: {proj['status']}，矛盾 {len(proj['contradictions'])}，阻塞 {proj['blocked_count']}")
        print(f"  与父分支差异:")
        if "task_status" in diff:
            print(f"    任务状态: {diff['task_status']['parent']} -> {diff['task_status']['branch']}")
        for sid, ch in diff["steps_changed"].items():
            print(f"    步骤 {sid}: " + ", ".join(f"{f} {v['parent']} -> {v['branch']}" for f, v in ch.items()))
        for c in diff["contradictions_added"]:
            print(f"    新增矛盾: {c[0]} (事件 {list(c[1])})")
        for c in diff["contradictions_resolved"]:
            print(f"    消解矛盾: {c[0]}")

    print("\n########## 隔离性检查 ##########")
    trunk = db.get_task_state("order-1001")
    print(f"主干状态仍为: {trunk['status']}（分支回放未污染原始记录）")
    print(f"存储计数: {db.counts()}")
    print("\n提示：启动服务后可用 GET /api/tasks/order-1001/timeline 查看时间线，")
    print("      GET /api/branches 查看分支与差异。")


if __name__ == "__main__":
    main()
