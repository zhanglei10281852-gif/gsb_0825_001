# 分布式任务事件回放服务

本地化、自包含的事件溯源（event-sourcing）后端：多个业务服务并发上报同一任务的执行事件，服务保存**不可变原始事件**，并通过确定性重放持续重建可解释的任务状态；支持乱序/重复/延迟事件、矛盾事件检测、假设回放（what-if）分支与下游重算。无外部托管依赖，存储使用内嵌 SQLite。

## 快速开始

```bash
pip install -r requirements.txt

# 生成示例数据（demo.db）
python -m app.seed demo.db

# 启动服务（Windows PowerShell）
$env:REPLAY_DB='demo.db'; uvicorn app.main:app --port 8000
# 或 Windows cmd: set REPLAY_DB=demo.db && uvicorn app.main:app --port 8000
```

不设置 `REPLAY_DB` 时默认使用 `replay.db`。

```bash
# 运行全部自动化测试
pytest -v
```

## 事件模型

| 字段 | 说明 |
|---|---|
| `task_id` | 任务标识 |
| `source_service` / `source_seq` | 来源服务与其单调序号 |
| `event_time` | 事件时间（ISO-8601） |
| `event_type` | `TASK_CREATED / STEP_STARTED / STEP_COMPLETED / STEP_FAILED / TASK_COMPLETED / TASK_FAILED` |
| `step_id` | 步骤标识（任务级事件为 null） |
| `payload` | 结果负载，`STEP_COMPLETED` 用 `payload.output` 表示步骤结果 |
| `idempotency_key` | 全局幂等键（唯一约束） |
| `causal_deps` | 因果依赖：前置事件的幂等键列表 |

## API

| 方法/路径 | 说明 |
|---|---|
| `POST /events` | 批量上报事件。幂等：同键同内容为重复（去重），同键不同内容拒绝并记入矛盾 |
| `GET /tasks/{id}/events` | 不可变原始日志（到达顺序）+ 被拒绝的上报尝试 |
| `GET /tasks/{id}/timeline` | 重放后的执行时间线（确定性顺序）+ 当前阻塞事件 |
| `GET /tasks/{id}/state` | 当前任务状态与每步状态 |
| `GET /tasks/{id}/blocked` | 阻塞事件及原因（`missing_dependency` / `dependency_blocked`） |
| `GET /tasks/{id}/conflicts` | 矛盾事件（同源同序号不同内容、同步骤不同结果、幂等键复用） |
| `POST /tasks/{id}/branches` | 基于某步骤创建回放分支（替换该步骤结果，可附 `extra_events` 重新完结下游） |
| `POST /branches/{id}/branches` | 从分支继续派生分支（嵌套回放） |
| `GET /branches/{id}/state` / `timeline` | 分支视图 |
| `GET /branches/{id}/diff` | 分支与其来源（原任务或父分支）的字段级差异 |

## 关键设计

- **不可变日志**：事件只追加，不更新不删除。所有视图都是读取时从日志重新归约出来的，因此服务重启后状态天然一致；崩溃恢复不需要任何修复逻辑。
- **确定性归约**（[app/reducer.py](app/reducer.py)）：
  1. 同源同序号但内容不同 → 幂等键字典序最小者生效，其余标记为矛盾并剔除；
  2. 因果依赖全部已应用的事件才可应用，按 `(event_time, source_service, source_seq, idempotency_key)` 排序；
  3. 归约到不动点后仍未应用的事件即阻塞，区分“依赖从未上报”与“依赖本身被阻塞”；
  4. 同一步骤多个不同完成结果 → 确定性顺序中靠后者生效，并记录 `step_result_conflict`。
- **迟到收敛**：前置事件迟到时，被阻塞事件只是暂缓应用；前置到达后重新归约即可收敛，历史数据不被覆盖。
- **并发幂等**：写入在单事务 + 写锁内完成，幂等键唯一约束兜底；重复请求/并发上报/重试不会产生重复状态。分支创建同样以幂等键去重。
- **分支隔离**：分支只是“替换某个步骤终结事件”的声明（保存原事件的幂等键与因果位置），读取时从原始日志逐层派生分支视图；任何回放都不写原始日志，因此原始记录与其他分支完全不受污染。下游事件因依赖键不变仍可解析，从而在新基线上被重新归约（下游重算）；也可用分支私有 `extra_events` 注入重新执行后的下游结果。

## 示例数据

`python -m app.seed` 写入 `order-001`：事件乱序到达、一条 `notify` 事件先于其前置 `charge` 到达（初始阻塞、随后自动收敛）、一次重复上报、一对矛盾事件（金额 199 vs 999）。种子脚本会打印可直接执行的 curl 命令。

## 项目结构

```
app/
  db.py       # SQLite 连接与 schema（events / rejected_events / branches）
  models.py   # 请求模型
  reducer.py  # 确定性归约、分支有效事件计算、状态 diff（纯函数）
  store.py    # 幂等写入与查询
  main.py     # FastAPI 路由与应用工厂 create_app(db_path)
  seed.py     # 示例数据
tests/
  conftest.py # 测试装置（临时库 + 真实 uvicorn 服务器）
  test_service.py
```
