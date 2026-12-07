# 架构任务路线图：对照《Temporal Agent 控制平面深拆》的采纳与防御

> 评审日期：2026-08-09
> 依据：`docs/temporal-agentic-control-plane-deep-dive.md` + 其引用链接核验（原始博客、temporal-ai-agent、Worker Versioning、Nexus MCP demo、Gradient Labs、AI Cookbook、event-driven 资源）
> 定位基准：`README.md`、`docs/agentos-durable-process-platform.md`
> 目的：区分「符合定位 → 直接采纳」「好但会走窄 → 防御性采纳」「会走窄 → 显式不采纳」，并据此给出任务清单。

## 一、核心判断

deep-dive 文档对本项目是 **adapter 层与工程实践的设计清单 + 对既有方向的背书**，不是架构教条。

- **符合定位（采纳即巩固）**：控制/数据平面分离、粗粒度资源型 workflow、Governed Action、预算限额、幂等贯穿、账本+投影可解释性。这些是引擎中立的工程原则，文档确认了本项目已做的选择。
- **好但会走窄（需防御）**：Temporal 中心化、四种 Agent 形态 core 化、Nexus 成为跨团队唯一机制、Temporal 版本/可见性语义泄漏进公共契约。
- 生态事实支撑：Temporal 官方 AI Cookbook 是**模式驱动、非框架中心**（对话型/streaming/versioning/cost 均未覆盖）；`temporal-ai-agent` 自述 **demo not product**。GoAgent 的多 backend、streaming、版本、预算、投影能力已领先官方 cookbook，不应回退到 "Temporal agent 框架" 定位。

## 二、对齐矩阵

| 文档主张 | 本项目对应 | 分类 |
|---|---|---|
| 控制/数据平面分离、history 只存紧凑命令与引用 | claim-check 贯穿（ArtifactRef/LedgerDataRef 外置、plan 事件入 Postgres、Redis 仅 live transport） | ✅ 直接采纳 |
| 以业务资源划分粗粒度 workflow；非每条事件都一条 workflow | `agentos-plan-<id>`/`agentos-process-<id>`；CapabilityRunBatch 不逐记录展开 | ✅ 直接采纳 |
| Governed Action：dry-run/风险/审批/执行/补偿/幂等 | `agentos/process/action.go` 完整模型 + REST + Postgres；plan 审批审计化已打通（P0-3） | ✅ 直接采纳 |
| 预算/限额/超时一等公民 | `PlanPolicy` 10 项约束 + 多层守卫 + CAN 阈值 | ✅ 直接采纳 |
| 幂等键贯穿；at-least-once ≠ exactly-once | 全仓 spec 强制 IdempotencyKey；control/signal/事件去重 | ✅ 直接采纳 |
| 可解释 = 账本 + 投影，不靠高频 Query | LedgerRuntime + ProjectionRuntime + PlanDebugTrace + 审计端点 | ✅ 直接采纳 |
| 版本化作为功能（GetVersion/Worker Versioning） | 预算已做；**process 层已有 CAN marker**（`process_workflow.go:70`）；plan/trigger 仍零 GetVersion | ⚠️ 采纳缺口（任务 P0-1 剩余） |
| 长循环周期性 Continue-As-New | PlanWorkflow/AgentWorkflow 有 CAN；**ProcessWorkflow 已补 CAN**（`process_workflow.go:118-135`） | ✅ 已闭环（P0-2） |
| 审批是可审计业务对象（approver/依据/策略版本/过期） | plan 审批已转为可审计 gate：`RunPlanStatus.Approval`（gate 快照+decision，含 approver/理由/策略版本/过期）；PlanDelta 重规划后旧批准失效 | ✅ 已闭环（P0-3） |
| 跨团队 Agent 作为版本化能力服务（Nexus） | CapabilityCatalog + external backends；`nexus-rpc` go.mod 死依赖、零使用 | 🔶 防御性采纳（任务 P1-7） |
| 四种 Agent 形态（含 ambient/DAPER） | 对话型=conversation 层已做；事件型/ambient 未进 core | 🔶 防御性采纳（任务 P2-8） |
| SearchAttributes 可观测性 | agentfw 原生每轮 upsert；**plan/process 已按 lifecycle 动态 upsert**（`goagent.lifecycle_state` 在 blocked/failed/succeeded 等迁移时刷新） | ✅ 已闭环（P1-4）+ 防御（不进公共契约） |

## 三、走窄风险与防御边界（写进设计规则）

1. **Temporal 中心化**：文档主张全部 Temporal workflow 化。防御：`agentos/core|control|process` 保持零 Temporal import（import-boundary 测试已锁定）；新功能一律走 port 抽象，Temporal 特性留在 `agentos/temporal` adapter。
2. **四种形态 core 化**：ambient/DAPER 的冷却、去重窗口、升级阈值是**领域策略**，不是 OS 原语。防御：四形态是应用层模式；ambient/事件型只允许出现在参考发行版（如 AiSOC）。
3. **Nexus 唯一机制**：Nexus 只解决 Temporal-to-Temporal；跨 backend（HTTP/gRPC/LangGraph/OpenCode）契约是更宽的差异化。防御：跨团队服务契约原则保留（CapabilityCatalog）；Nexus 仅作 `temporal_external` adapter 的可选增强，`nexus-rpc` 不得进公共 API。
4. **Temporal 语义泄漏进公共契约**：GetVersion/Worker Versioning/SearchAttributes/Workflow Query 全部是 Temporal 特有。防御：公共契约的版本/可见性语义引擎中立；上述机制只在 adapter 层实现。
5. **单写者教条化**：workflow ID 隔离执行状态，不自动解决外部数据库并发写。防御：单写者/资源 workflow 是领域决策（reference distribution 决定），AgentOS 提供原语（按 ID 串行）不强制模式。
6. **治理身份过重**：文档是"企业级"叙事。防御：保持 control（轻）/process（重）分层，简单 run（Mode 1/2/3）不强制挂审批/审计/投影。

## 四、任务清单

### P0 — 采纳缺口，直接补（走窄风险≈0）

- [x] **P0-1a process workflow 补 `workflow.GetVersion` 迁移分支（✅ 完成）**
  - 位置：`agentos/temporal/process_workflow.go`
  - 动作：新增 marker `processContinueAsNewVersionMarker = "agentos-process-continue-as-new"`（`process_workflow.go:31-38`），`ProcessWorkflow` 在版本校验后 `workflow.GetVersion(..., DefaultVersion, 1)`（`process_workflow.go:70`）。旧执行重放走 pre-CAN 循环，新执行走有界历史循环。
  - 验证：`go vet`/`go build`/`go test ./agentos/... ./internal/...` 全绿；新增 CAN/continuation/timer-carry 测试覆盖。
- [ ] **P0-1b plan/trigger workflow 补 `workflow.GetVersion` 迁移分支（剩余）**
  - 位置：`agentos/temporal/plan_workflow.go`、`trigger.go`、`workflow_versioning.go`
  - 背景：agentfw 原生层已有 3 个 marker（`internal/agentfw/orchestration/workflow.go:73-81`）；agentos/temporal 层仅 `currentPlanWorkflowVersion` 等常量 + `validateWorkflowVersion` 兼容窗口（`workflow_versioning.go:9-62`）。窗口只管部署时间窗，不管旧 history 的结构性变更重放（改计时器/Signal 处理/调度顺序时新代码在旧 history 上无分支可走）。
  - 动作：对未来的结构性变更引入 marker 分支；`TriggerDispatchWorkflow` 已 v2（历史断崖升级信号）作为首个审视对象。
- [x] **P0-2 ProcessWorkflow 增加 Continue-As-New（✅ 完成）**
  - 位置：`agentos/temporal/process_workflow.go`
  - 背景：PlanWorkflow/AgentWorkflow 都有 CAN；ProcessWorkflow 无，长生命周期 process 历史无界增长。对齐文档"长循环应周期性 Continue-As-New"。
  - 动作：`evaluateProcessContinuation`（`process_workflow.go:151-165`）双阈值——主动 `ContinueAsNewEvents` 优先于上限 `MaxHistoryEvents`（验证保证前者 ≤ 后者）；循环顶部求值 `workflow.GetInfo(ctx).GetCurrentHistoryLength()`，触发即 `workflow.NewContinueAsNewError`（`process_workflow.go:118-135`）。`continuedProcessWorkflowInput` 携带 `ContinuationCount` + timer 状态（`process_workflow.go:172-178`）；`newProcessWorkflowTimers` 对 carried timer 直接沿用已计算的 FireAt/Fired，避免 after_seconds 计时漂移（`process_workflow.go:203-234`）。
  - 安全论证：持久化 process store 是状态源（`CreateProcess` 幂等），CAN 重跑 `StartProcessActivity` 幂等续上；信号重投靠幂等键去重，handoff 窗口短暂。
  - 验证：`TestProcessWorkflowContinuesAsNewWhenHistoryLimitReached`、`TestProcessWorkflowContinuesAsNewOnContinueAsNewEvents`、`TestProcessWorkflowDoesNotContinueAsNewWithoutPolicy`、`TestEvaluateProcessContinuation`、`TestContinuedProcessWorkflowInputCarriesTimers`、`TestNewProcessWorkflowTimersUsesCarriedState` 全绿。
- [x] **P0-3 审批门统一与审计化（✅ 完成）**
  - 位置：`agentos/control/plan.go`、`internal/usecase/agentosplan/{state,events,approval}.go`、`agentos/temporal/plan_workflow.go`
  - 背景：plan 审批是二元 blocked→approved 迁移（`approvePlanFromSignal` 仅 blocked→approved），无 approver/依据/策略版本/过期，与 process 层完整 GovernedAction 双轨并行。
  - 动作（复用 GovernedAction 语义，不另建机制）：
    - 公共契约 `RunPlanStatus.Approval`（`agentos/control/plan.go`）：`PlanApprovalStatus{LifecycleState, Gate, Decision}`。`Gate` 快照 = 动作摘要 + 精确 node 引用 + 风险理由 + **策略版本** + 过期时间（`ExpiresAt` 由 `ApprovalTimeoutSeconds` 推导）；`Decision` = approved/actor/理由/策略版本/decided-at（对齐 `ActionApprovalDecision` 形状）。
    - 引擎中立推导：`PlanApprovalPolicyVersion`（policy+node 集合的确定性指纹）+ `NewPlanApprovalGate`（`approval.go`）。`plan.blocked` 事件由 workflow 携带 gate 快照；`plan.approved`/`plan.rejected` 携带 decision。
    - 重规划失效：reducer 的 `expand` 在拓扑扩张时把已决 gate 置为 `stale`（`state.go`），旧批准对新区块不再生效；decision 校验（`PlanApprovalDecisionFromSignal`）对 stale/已决 gate 报 `ErrInvalidSignal`。
    - 审计落账：事件 payload 增加 `approval` 键（`PlanEventPayloadApproval`），blocked/approved/rejected 的 ledger 事件完整记录 gate 与 decision；idempotency identity 纳入 approval 字段，不同 actor/理由产生不同幂等键。
    - 兼容：遗留 blocked 快照（无 gate）批准时懒建 gate 快照；对运行中计划的 reject 不虚构 gate（decision 仅入 ledger）。
  - 验证：`TestStateApprovalGateLifecycle`、`TestStateApprovalMarkedStaleOnExpansion`、`TestPlanApprovalDecisionRejectsAlreadyDecidedGate`、`TestPlanWorkflowApprovalDecisionPersistedToEventLedger` 等 12 个新用例；`go vet`/`go build`/`go test ./...` 全绿；import-boundary 通过（公共契约零 Temporal 依赖）。

### P1 — 采纳缺口 + 防御处置

- [x] **P1-4 plan/process workflow 的 search attributes 动态 upsert（✅ 完成）**
  - 位置：`agentos/temporal/search_attributes.go`（新）、`plan_workflow.go`、`process_workflow.go`
  - 背景：SA 只在启动时设置一次、状态恒为 "running"（`plan_runtime.go:837`、`process_runtime.go:234`）；agentfw 原生每轮 `syncRunSearchAttributes`（`internal/agentfw/orchestration/search_attributes.go:53-80`）。"等待审批超 SLA" 的 SA 检索目前只对原生路径成立。
  - 动作：
    - 共享 helper `syncLifecycleSearchAttributes`（`search_attributes.go`）：复用现有 `goagent.run_id`/`goagent.lifecycle_state` 键（`orchestration.SearchAttrRunID` 等常量，部署前置 `scripts/temporal/create-namespace.sh` 已注册），`workflow.UpsertTypedSearchAttributes` merge 语义，失败仅 Warn（best-effort 可观测性）。
    - `PlanWorkflow`：新增 GetVersion marker `planSearchAttributesVersionMarker`（`plan_workflow.go:57`），`syncLifecycle` 闭包做**变化检测**（只有 lifecycle 变化才 upsert，避免每轮 no-op 污染 history）；挂在验证失败/CEL 失败路径与主循环每次迭代后（`plan_workflow.go:98-133`）。
    - `ProcessWorkflow`：新增 GetVersion marker `processSearchAttributesVersionMarker`（`process_workflow.go:38-41`），`syncLifecycle` 挂在 CAN 分支前、`selector.Select` 后与 terminal 返回前（`process_workflow.go:121-152`）。
  - 兼容：两个 marker 都按 `DefaultVersion→1` 迁移；旧执行重放时 marker 返回 DefaultVersion、helper 直接返回，history 不新增 upsert 事件。plan 侧这是首个 GetVersion 调用点，为 P0-1b 的 marker 模式做了铺垫。
  - 验证：`TestPlanWorkflowLifecycleSearchAttributes`（running→blocked→succeeded 依次可检索）、`TestProcessWorkflowLifecycleSearchAttributes`（waiting/canceled）、`TestProcessWorkflowSearchAttributesUpsertErrorDoesNotFailWorkflow`（upsert 失败不 fail run）；`go vet`/`go build`/`gofmt`/`go test ./agentos/... ./internal/... ./pkg/...` 全绿；import-boundary 通过。
- [ ] **P1-5 版本化部署评估：Worker Versioning vs 手工版本常量**
  - 位置：`agentos/temporal/workflow_versioning.go`、`docker-compose.dev.yml`（Temporal 1.29.6.1）、Makefile
  - 背景：官方 Worker Versioning 要求 blue-green/rainbow（滚动部署不兼容）、go-sdk≥1.35（当前 sdk v1.31.0）。自托管单 binary 部署下，务实中间态 = 保留版本常量兼容窗口 + 全面 GetVersion。
  - 动作：评估最小升级路径（sdk/server 版本 + build ID 方案）；若短期不动，把决策与理由写进 `workflow_versioning.go` 头部注释。
- [ ] **P1-6 per-attempt 幂等键语义文档化 + 非幂等下游约束**
  - 位置：`agentos/temporal/plan_workflow.go:1093-1116`、`internal/usecase/agentosplan/events.go:255-278`
  - 背景：`NodeStartIdempotencyKey` 含 attempt（`events.go:255-278`），每 attempt 内重试幂等，跨 attempt 不幂等——节点"请求已达但响应丢失"后新 attempt 用新 key 重执行，未先查询前一次结果。
  - 动作：文档化该语义；对非幂等下游（付款/通知类）约束 `MaxAttempts=1` 或要求业务侧按 RunID 去重。
- [ ] **P1-7 Nexus 死依赖处置 + 跨团队契约机制定边界**
  - 位置：`go.mod:42`（nexus-rpc）、`internal/repo/agentos/temporalexternal/backend.go:99`
  - 背景：`nexus-rpc/sdk-go` 零使用；`temporal_external` 直接 `ExecuteWorkflow` 点对点调用外部 workflow，无服务契约/SLA/namespace allowlist。
  - 动作：二选一——(a) 删除死依赖；(b) 作为 `temporal_external` adapter 的可选增强引入（Nexus Endpoint 封装服务契约）。**不**作为公共 API 依赖；跨 backend 契约继续由 CapabilityCatalog + external backend 契约承担。

### P2 — 防御规则落地（防走窄）

- [ ] **P2-8 在 `docs/agentos-durable-process-platform.md` 追加设计规则**
  - 规则 A：四种 Agent 形态（对话/事件/ambient/协作）是应用层模式，不进 core；ambient/DAPER 只允许在参考发行版实现。
  - 规则 B：跨团队服务契约是公共原则；Nexus 仅作 adapter 增强，`nexus-rpc` 不进公共 API。
  - 规则 C：公共契约引擎中立（版本/可见性/审批机制语义留在 temporal adapter）。
  - 规则 D：单写者/资源 workflow 是领域决策；AgentOS 提供原语不强制模式。
- [ ] **P2-9 审查问题清单去 Temporal 化**
  - 位置：新增 `docs/review-checklist-engine-neutral.md` 或并入平台文档
  - 动作：把 deep-dive 的八条审查问题改写为引擎中立版本（"更改任何耐久内核的控制流后…"），作为新发行版/新 backend 的公共验收 checklist。
- [ ] **P2-10（可选）`examples/aisoc` 参考发行版**
  - 位置：`examples/aisoc`
  - 动作：以 AiSOC 场景验证四形态在应用层落地（alert→ResourceRef、case→Spec、investigation→RunPlan、response→GovernedAction、hunt→Workset），反向校验 core 不外溢领域名词。

## 五、验收标准

- P0-1/2/3 完成后：`go vet`、`go build`、`go test ./...` 全绿；新增 GetVersion marker / CAN / 审批审计用例覆盖重放确定性与过期批准失效。
- P0-1/2 需在 `agentos/temporal` 加 workflow determinism 测试（Makefile `check-workflow-determinism`）。
- ✅ P1-4 已完成：plan/process 在 blocked/waiting/failed/succeeded/canceled 等迁移时 upsert `goagent.lifecycle_state`；检索前置仍为集群已注册 SA（`scripts/temporal/create-namespace.sh`）。
- P2-8/9 完成后：无需改代码，仅文档；由 import-boundary 测试兜底公共契约不被污染。
