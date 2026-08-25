# task-event-replay

一个可在**本地独立运行**的分布式任务事件回放服务（仅后端 + HTTP API，无前端）。

多个业务服务并发上报同一任务的执行事件；事件可能**重复、乱序、延迟到达，或暂时缺少前置事件**。服务把原始事件保存为**不可变的追加日志**，并**始终从日志确定性地重算**任务状态——而不是就地修改历史。因此迟到的前置事件到达后，任务会**自动收敛**到一致结果；进程崩溃重启后也不会产生重复或错乱的状态。

同时提供**假设回放（what-if replay）**能力：基于任意执行步骤创建**隔离的分支**，替换该步骤的结果并**重算下游**，与原始执行对比差异；分支之间以及分支与主线之间**完全隔离**，且分支可继续派生。

---

## 核心设计（为什么它满足全部要求）

| 要求 | 实现方式 |
| --- | --- |
| 不可变原始事件 | `events` 表**只追加**，任何代码路径都不修改/删除已存事件（[repository.ts](file:///e:/newGsb/generated/question-exchange/questions/GSB-001/Poseidon/src/repository.ts)）。 |
| 乱序 / 延迟 / 缺前置 | 状态不落库，每次读取都由 [reducer.ts](file:///e:/newGsb/generated/question-exchange/questions/GSB-001/Poseidon/src/reducer.ts) 对日志做**因果拓扑排序 + 确定性重算**。缺失的前置步骤 → `blocked`，补齐后**自动收敛**，无需覆盖历史。 |
| 重复 / 幂等 | `idempotency_key` 上的 **UNIQUE 索引**：重复上报为 no-op，返回既有事件。 |
| 并发 + 崩溃重启 | SQLite **WAL + 事务** 提供本地 ACID 持久化；状态永远从日志重算，重启后结果完全一致，不产生重复状态。 |
| 矛盾事件 | 同一步骤出现**不同**结果声明时标记为 `contradictory`，确定性选出规范值（`eventTime` 最新胜出），并保留全部冲突变体供排查。 |
| 假设回放 / 分支隔离 / 下游重算 | 分支只存**覆盖值（override overlay）**，不复制/改动日志。重算时把覆盖层叠加到基础日志上，下游自动重新计算。分支可从主线或其他分支派生，互不污染。 |

事件的结果通过**声明式 compute 规范**描述（`value` / `sum` / `product` / `scale` / `min` / `max` / `formula`），这样上游一旦被回放覆盖，下游即可自动重算。`formula` 使用内置的**安全表达式求值器**（仅 `+ - * /` 与括号，无 `eval`）。

---

## 环境要求

- **Node.js ≥ 20.6.0**（使用内置测试运行器；通过 `tsx` 直接运行 TypeScript）
- 无需任何外部托管服务。存储为本地 SQLite 文件（`better-sqlite3`）。

## 安装

```bash
npm install
```

## 运行

```bash
# 1) 载入示例数据（幂等，可重复运行），并打印收敛状态 + 一个演示回放分支
npm run seed

# 2) 启动 HTTP 服务（默认 http://127.0.0.1:3000，数据文件 data/events.db）
npm start
```

可用环境变量：`PORT`（默认 `3000`）、`HOST`（默认 `127.0.0.1`）、`DB_FILE`（默认 `data/events.db`；设为 `:memory:` 用于临时运行）。

## 测试

```bash
npm test        # 运行全部自动化测试
npm run typecheck   # 仅做 TypeScript 类型检查
```

覆盖场景：**事件乱序与补全、并发幂等、崩溃后状态恢复、分支隔离、下游重算、矛盾检测、HTTP 端到端**。

---

## 示例数据说明

[examples/sample-events.json](file:///e:/newGsb/generated/question-exchange/questions/GSB-001/Poseidon/examples/sample-events.json) 刻意构造了各种“脏”情况，任务 `order-1001` 的步骤依赖为：

```
validate → price_items ┐
validate → discount    ├→ subtotal → tax ┐
                       ┘                  ├→ total
                          subtotal ───────┘
```

- **乱序**：`total`、`tax` 在其上游 `subtotal` 之前出现。
- **重复**：`total` 事件出现两次（相同 idempotencyKey）→ 只存一条。
- **矛盾**：`discount` 被 `promo-svc` 报为 50、被 `promo-svc-replica` 报为 30 → 标记 `contradictory`，规范值取最新时间的 30。

`npm run seed` 输出的收敛结果：

```
discount     contradictory  value=30
price_items  completed      value=200
subtotal     completed      value=170   (= 200 - 30)
tax          completed      value=17    (= subtotal * 0.1)
total        completed      value=187    (= subtotal + tax)
validate     completed      value=1
```

并演示一个回放分支「若 discount = 80」：`subtotal 170→120, tax 17→12, total 187→132`，而主线保持不变。

---

## API 速查

以 `curl` 为例（服务运行在 `127.0.0.1:3000`）。

### 上报事件（单条或数组，幂等）

```bash
curl -s -X POST http://127.0.0.1:3000/events \
  -H 'content-type: application/json' \
  -d '{
    "taskId": "order-1001",
    "stepKey": "subtotal",
    "eventType": "STEP_RESULT",
    "sourceService": "pricing-svc",
    "sourceSeq": 5,
    "eventTime": 1700000005000,
    "idempotencyKey": "order-1001:subtotal:pricing-svc:5",
    "causalDeps": ["price_items", "discount"],
    "payload": { "compute": { "kind": "formula", "expr": "price - disc",
      "vars": { "price": "price_items", "disc": "discount" } } }
  }'
```

响应含 `duplicate` 标志与**重算后的当前状态**。首次插入返回 `201`，重复上报返回 `200` 且 `duplicate: true`。

### 查询

| 方法 & 路径 | 说明 |
| --- | --- |
| `GET /tasks` | 所有任务 id |
| `GET /tasks/:taskId/events` | 原始不可变事件（按摄入顺序） |
| `GET /tasks/:taskId/timeline` | 执行时间线（按事件时间，标注被取代的事件） |
| `GET /tasks/:taskId/state` | 当前状态；`?branch=<id>` 查看某分支 |
| `GET /tasks/:taskId/blocked` | 阻塞原因与缺失前置依赖 |
| `GET /tasks/:taskId/contradictions` | 矛盾事件及其变体 |

### 回放分支

```bash
# 基于步骤 subtotal 创建回放分支，把结果覆盖为 500
curl -s -X POST http://127.0.0.1:3000/tasks/order-1001/branches \
  -H 'content-type: application/json' \
  -d '{ "forkStepKey": "subtotal", "overrideValue": 500, "label": "如果小计是500" }'
```

| 方法 & 路径 | 说明 |
| --- | --- |
| `GET  /tasks/:taskId/branches` | 列出主线 + 所有分支 |
| `POST /tasks/:taskId/branches` | 创建分支：`forkStepKey`、`overrideValue`，可选 `parentBranchId`（从其他分支派生）、`branchId`（幂等创建）、`label` |
| `GET  /tasks/:taskId/branches/:branchId/state` | 分支重算后的状态 |
| `GET  /tasks/:taskId/branches/:branchId/diff` | 分支 vs 基线差异；`?base=<id>` 指定对比基线 |

---

## 状态语义

**步骤状态**：`pending`（等待自身结果或依赖）｜`blocked`（缺失/失败/循环依赖）｜`completed`｜`failed`｜`contradictory`。

**任务状态**由步骤聚合：`contradictory` > `failed` > `blocked` > `in_progress` > `completed`（`empty` 表示无事件）。

---

## 项目结构

```
src/
  types.ts        领域模型（事件、状态、分支、compute 规范）
  db.ts           SQLite 连接与建表（WAL、幂等唯一索引）
  repository.ts   仅追加的事件日志 + 分支存储（数据访问层）
  reducer.ts      确定性重算引擎（拓扑排序、compute 求值、阻塞/矛盾判定）
  service.ts      业务编排（摄入、查询、分支/回放/差异）
  app.ts          Fastify HTTP 路由（可注入内存库用于测试）
  server.ts       进程入口（文件型 SQLite，优雅关闭）
  seed.ts         载入示例数据并演示回放
examples/
  sample-events.json  可直接使用的示例数据
test/
  ordering.test.ts       乱序到达与补全、确定性重算
  idempotency.test.ts    并发幂等、崩溃后状态恢复
  branch.test.ts         分支隔离、下游重算、派生分支、幂等建分支
  contradiction.test.ts  矛盾检测、失败传播、时间线标注
  api.test.ts            HTTP 端到端
```
