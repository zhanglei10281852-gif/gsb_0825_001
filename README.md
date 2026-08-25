# 分布式任务事件回放服务（Event Sourcing + What-if Replay）

本地可运行的后端服务。多个业务服务并发上报同一任务的执行事件（事件可能重复、乱序、延迟、
缺少前置），服务保存**不可变的原始事件日志**，并持续重放出**可解释的任务状态**
（时间线、当前状态、阻塞原因、矛盾事件）。迟到的前置事件到达后自动收敛，历史数据永不覆盖。
还支持**假设回放分支**：替换某个步骤的结果，重算下游状态，比较差异；分支可继续派生，
且绝不污染原始记录或其他分支。

仅依赖本地 SQLite 文件，**无需任何外部托管服务**（无 Redis / MQ / 外部 DB）。

## 1. 快速开始

```bash
# 1) 安装依赖（Python 3.10+，推荐 3.11）
pip install -r requirements.txt

# 2) 载入示例数据（乱序分批到达 + 矛盾事件 + 两个回放分支），直接观察完整流程
python scripts/seed.py --reset

# 3) 启动服务
python -m uvicorn app.main:app --host 127.0.0.1 --port 8000
# 接口文档（Swagger）： http://127.0.0.1:8000/docs
```

数据库默认在 `./data/event_replay.db`，可用环境变量 `EVENT_REPLAY_DB` 覆盖。
重复运行 seed 是幂等的（重复事件自动去重）。

## 2. 示例数据演示了什么

`sample_data/sample_events.json` 包含两个任务：

- **order-1001**：事件分两批“乱序”到达。第一批里下游事件 `e3/e6` 先到、前置 `e2/e5`
  缺失，`e3` 还被重复上报一次——此时状态为 RUNNING，3 条事件被阻塞并给出阻塞原因；
  第二批迟到的 `e2/e5` 到达后，任务**自动收敛**为 FAILED，因果顺序为
  `e1→e2→e3→e4→e5→e6`（与接收顺序无关）。
- **order-1002**：包含矛盾事件——任务同时有成功/失败终态（`TASK_DUAL_TERMINAL`、
  `TASK_STATUS_CONFLICT`）、终态后又出现步骤事件（`TASK_EVENT_AFTER_TERMINAL`）。
- 两个分支：`charge-succeeded`（假设扣款步骤 `e5` 成功）重算后下游 `TASK_FAILED`
  变成新的矛盾点；子分支 `task-succeeded-counterfactual` 再把 `e6` 替换为
  `TASK_SUCCEEDED`，矛盾消解、任务变 SUCCEEDED。主干始终保持 FAILED 不变。

## 3. API 一览

| 方法 & 路径 | 说明 |
| --- | --- |
| `POST /api/events` | 上报单条事件（幂等：相同 `event_key` 重复提交返回 `deduped`） |
| `POST /api/events/batch` | 批量上报事件 |
| `GET /api/tasks` | 任务列表及当前状态 |
| `GET /api/tasks/{task_id}` | 当前状态：status、各步骤结果、阻塞、矛盾、因果顺序 |
| `GET /api/tasks/{task_id}/timeline` | 执行时间线（applied / blocked 标注 + 矛盾清单） |
| `GET /api/tasks/{task_id}/events` | 不可变原始事件（按接收顺序，只追加） |
| `POST /api/branches` | 创建假设回放分支（可指定 `parent_branch_id` 派生） |
| `GET /api/branches?task_id=` | 分支列表（含投影状态与 `diff_vs_parent` 差异） |
| `GET /api/branches/{branch_id}` | 分支详情、重算结果、与父分支差异 |
| `GET /api/branches/{branch_id}/timeline` | 分支时间线（合成事件标注 `synthetic: true`） |
| `POST /api/admin/rebuild` | 从原始日志强制重建全部投影（演示崩溃恢复） |
| `GET /health` | 健康检查与存储计数 |

### 上报事件示例

```bash
curl -X POST http://127.0.0.1:8000/api/events -H 'Content-Type: application/json' -d '{
  "event_key": "evt-1001-e2",
  "task_id": "order-1001",
  "source_service": "validator",
  "source_seq": 1,
  "event_time": "2026-08-25T10:00:05+00:00",
  "event_type": "STEP_STARTED",
  "step_id": "validate",
  "payload": {},
  "deps": ["evt-1001-e1"]
}'
```

事件字段：`event_key`（幂等键）、`task_id`、`source_service`、`source_seq`（来源内递增）、
`event_time`、`event_type`（`TASK_STARTED/TASK_SUCCEEDED/TASK_FAILED`、
`STEP_STARTED/STEP_SUCCEEDED/STEP_FAILED`）、`step_id`、`payload`、`deps`（因果依赖的
事件幂等键列表）。

### 创建分支示例

```bash
curl -X POST http://127.0.0.1:8000/api/branches -H 'Content-Type: application/json' -d '{
  "task_id": "order-1001",
  "fork_event_key": "e5",
  "replacement": {"event_type": "STEP_SUCCEEDED", "payload": {"result": {"charged": 4200}}},
  "parent_branch_id": null,
  "label": "charge-succeeded"
}'
```

返回中 `projection` 是分支重算后的状态，`diff_vs_parent` 是与父分支的结构化差异
（任务状态变化、各步骤结果变化、新增/消解的矛盾、阻塞变化）。
在分支上再次调用并传 `parent_branch_id` 即可继续派生。

## 4. 自动化测试

```bash
python -m pytest tests/ -v
```

16 个用例覆盖：

| 测试文件 | 覆盖场景 |
| --- | --- |
| `tests/test_ordering.py` | 乱序/延迟到达、缺前置时阻塞（含阻塞原因）、迟到补全后自动收敛、时间线因果顺序、原始事件只追加不可变、序号冲突/双重终态/终态后事件/步骤未开始/因果环等矛盾检测 |
| `tests/test_idempotency.py` | 32 线程并发重复上报只落一条（1 accepted + 31 deduped）、批量重叠并发、相同幂等键不同内容判 conflict 且保留原始记录 |
| `tests/test_recovery.py` | 破坏物化投影后重启服务从原始日志完整重建、状态与分支逐字节一致、重建幂等无重复、恢复后继续上报迟到事件仍能收敛 |
| `tests/test_branches.py` | 替换步骤结果后下游重算（新矛盾浮现）、分支不污染主干/原始日志、父子分支与兄弟分支相互隔离、差异对比、分支校验、分支在迟到事件后收敛 |

## 5. 设计要点

```
app/
  models.py       Pydantic 模型（事件/分支入参校验）
  projection.py   纯函数投影引擎：DAG 确定性拓扑排序 + 阻塞传播 + 矛盾检测 + 状态机
  branching.py    假设分支：虚拟事件流（继承 event_key 使因果边不断裂）+ 递归父子派生 + 差异对比
  storage.py      SQLite：raw_events（只追加）/ branches / *_projections（可重建）
  main.py         FastAPI 路由与启动时重建
```

- **事件溯源**：`raw_events` 是唯一真相源，只追加、不修改、不删除；任务/分支状态都是
  由它确定性重放得到的物化投影。任何时刻 `POST /api/admin/rebuild` 或重启服务都能
  从日志重建出完全一致的状态——因此迟到事件“收敛”是重放的结果，而不是覆盖历史。
- **确定性排序**：按 `deps` 因果边做拓扑排序（Kahn + 堆，平局按 event_time/来源/序号），
  乱序、重复到达不影响结果。
- **阻塞与矛盾**：缺前置（或前置被阻塞/在因果环上）的事件进入 blocked 并给出原因；
  序号冲突、步骤结局冲突、任务双重终态、终态后事件、跨任务依赖等记为 contradictions，
  两者都在状态和时间线接口中可解释。
- **分支隔离**：分支替换只存在 `branches` 表中，重放时在内存里构造虚拟事件
  （不写 `raw_events`）；分支可递归派生，分支投影随主干事件到达自动重算。
- **并发与崩溃安全**：`event_key` 主键 + `INSERT OR IGNORE` 保证重复上报不产生重复行；
  进程内写锁串行化“写入 + 投影重建”并随事务提交；启动时全量重建，
  即使上次在写入中途中止也不会出现重复状态或损坏分支。
