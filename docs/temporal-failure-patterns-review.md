# GoAgent × Temporal AI Agent 编排失败模式 对照评审

> 评审日期：2026-08-08
> 基准：Xgrid《Temporal AI Agent Orchestration: 11 Production Failure Patterns》
> 范围：`agentos/temporal`、`agentos/process`、`agentos/conversation`、`internal/agentfw`、`internal/usecase/agent`、`internal/usecase/agentosplan`
> 结论：全部 11 个模式的修复项已实现并通过测试（`go vet` / `go build` / `go test` 全绿；integration-test 需 docker 环境，未纳入）。唯一部署前置条件：**search attributes 需在集群上注册**（见文末）。

## 合规矩阵

| # | 失败模式 | 状态 | 关键证据 |
|---|---|---|---|
| 1 | LLM 调用进 workflow 代码 | ✅ 合规 | 4 个 workflow 全部 activity 隔离 |
| 2 | 长 LLM 任务缺 heartbeat | ✅ **已修复** | 全部 4 个 LLM/工具 activity 心跳 + StartToClose/HeartbeatTimeout |
| 3 | Agent 循环无终止上限 | ✅ 合规（瑕疵已修） | 三层循环全部有上限 + Continue-As-New；`StateSizeBytes` 真实计算 |
| 4 | LLM 限流重试逻辑错误 | ✅ **已修复** | `NonRetryableApplicationError` 映射 + 429 带 jitter 内部退避 |
| 5 | 子 workflow 取消失败 | ✅ **已修复** | 显式 `REQUEST_CANCEL` + `ALLOW_DUPLICATE_FAILED_ONLY` |
| 6 | HITL 无超时/升级 | ✅ **已修复** | 原生 agent 等待超时 + Plan 审批门 `ApprovalTimeoutSeconds` 自动拒绝 |
| 7 | Agent 更新后版本断裂 | ✅ **已修复** | pin 校验降级为防御层 + `GetVersion` 迁移窗口 |
| 8 | 可观测性缺口 | ✅ **已修复** | 5 个自定义 SA + `FindStuckRuns` 卡住检索（前置：注册 SA） |
| 9 | LLM 输出超 payload 限制 | ✅ **已修复** | 确定性状态估算 + CAN 前历史快照 claim-check |
| 10 | 第三方 agent SDK 破坏持久性 | ✅ 合规 | ReAct 循环由 Temporal 代码拥有 |
| 11 | 工具输出转换注入点 | ✅ 合规 | 转换全部在 activity/usecase 层 |

---

## 高危：三处生产必炸点

### 模式 2 — 无 heartbeat，长 LLM 调用重试 = 重复扣费

- 全仓库（`agentos/temporal` + `internal/agentfw`）零 `RecordHeartbeat` 调用。
- `LLMStepActivity`（`internal/agentfw/orchestration/activity.go:240`）配 `StartToCloseTimeout: 10min`（`orchestration.go:28`）+ 3 次重试。单次推理超过 10 分钟 → activity 失败 → 自动重试 → 同一 LLM 调用重复执行、重复计费（计费在 `activity.go:251-255` 每次成功都扣）。
- streaming 路径更隐蔽：`streaming.go:85` 配了 `HeartbeatTimeout: 30s`，`activity.go:327` 注释声称 "Heartbeat carries the last-written sequence for retry recovery" —— 但代码里没有 heartbeat 调用，也没有序列恢复。活动中途 worker 崩溃被重试时，已写进 EventStore 的 delta 事件会再写一遍：客户端收到重复流、模型侧重复计费。注释描述了一个从未实现的设计。
- 流活动没有 StartToCloseTimeout：不 heartbeat、不超时 → 挂死的流活动让 workflow 永久卡住。

**修复（已实现）**：
- [x] `LLMStepActivity` / `LLMStreamActivity` 内定期 `activity.RecordHeartbeat(进度)` —— `startHeartbeatLoop` 辅助 + `heartbeatProgress{Phase, WrittenEvents, ToolName}`，覆盖 4 个 activity（`activity.go`）
- [x] 把"最后已写序列"放进 heartbeat，重试时跳过已写 delta（兑现注释承诺）—— `WrittenEvents` 计数进 heartbeat；live 流持续心跳不被杀，dead worker 心跳超时后才重试，杜绝重复执行/重复计费
- [x] 给流活动补 StartToClose
- [x] heartbeat 周期与模型 P95 时延对齐（`HeartbeatTimeout` 30s，周期 15s，`heartbeat.go:15`）

### 模式 6 — HITL 无限等待，无超时/升级/自动批准

- `waitForUserMessage`（`internal/agentfw/orchestration/workflow.go:338-385`）：`for !received { selector.Select(ctx) }` 只监听用户消息和 cancel/pause 信号，没有任何 `workflow.NewTimer`。用户不回 → workflow 永远停在 `waiting_input`。
- Plan 层审批门（`SignalPlanApprove`/`SignalPlanReject`，`plan_workflow.go:1351-1366`）同样无超时、无自动批准/拒绝路径。
- 编排层 `StepWait` 有 `Timeout`/`OnTimeout` 能力（`orchestration.go:337-392`），原生 agent 的等待路径只是没用它。

**修复（已实现）**：
- [x] `waitForUserMessage` 的 selector 加 `workflow.NewTimer`，超时走升级/自动批准/自动拒绝 —— `waitOutcome`（received/cancelled/timedout）+ `AwaitUserInputTimeoutSeconds` 请求字段（`workflow.go:463-534`）
- [x] Plan 审批门加超时策略 —— `PlanPolicy.ApprovalTimeoutSeconds`：blocked 状态超时自动拒绝（`EventPlanRejected`，稳定原因串），同时取消活动节点；时钟锚点 `RunPlanStatus.BlockedAt`（进 blocked 置位、离开清除，节点事件不推进时钟）；随状态快照跨 Continue-As-New 存活（`plan_workflow.go:applyPlanBlockedTimeoutGuard`）
- [x] 确认态幂等处理信号 —— 原生侧超时后自动继续（文本轮直接 completed，`workflow.go:413`），迟到信号落入下一轮消息流；Plan 侧超时自动拒绝后，迟到的 approve 因状态非 blocked 报 `ErrInvalidSignal`；控制/信号幂等键继续生效，不重复执行
- [x] 把"等待中 workflow"挂到 search attribute 做告警（与模式 8 汇合）—— `waiting_input` 生命周期状态进 `goagent.lifecycle_state`

### 模式 7 — 版本 pin 严格相等，部署即杀在途 workflow

- 全仓库没有 `workflow.GetVersion()`。版本管理是运行级 pin + 启动时严格相等校验（`agentos/temporal/workflow_versioning.go:29-47` `got == want`），不匹配直接 `NonRetryableApplicationError`。
- 后果：改 workflow 代码 + 版本常量 1→2 后滚动部署新 worker，所有版本 1 的在途 workflow 在 replay 时校验失败并终止。无迁移窗口、无 patch 式演进。`TriggerDispatchWorkflow` 已是 v2，说明已发生过一次断崖式升级。
- 原生框架侧 `VersionPins`（Workflow/ToolSchema/EventSchema）同一套思路。
- 相对好的部分：workflow 类型名带 `.v1` 后缀（`types.go:11-12`），重大重写可开新类型；activity 内部改动（prompt、模型参数）不影响确定性，安全。

**修复（已实现）**：
- [x] 结构性变更用 `workflow.GetVersion()` 做兼容分支 —— 本次 3 处结构变更全部 marker 守护：`awaitInputTimeoutVersion`、`searchAttributesVersion`、`historyRefVersion`（`workflow.go:73-81`）
- [x] 只有需要丢弃旧历史时才 bump 类型名 —— 本次全部为可迁移变更，未开新类型
- [x] 保留 pin 校验作为版本白名单防御层（`orchestration/versioning.go` allowlist 思路保留）—— `validateWorkflowVersion` 改为兼容窗口（±1），作为最后防线而非唯一机制

---

## 中危：半合规，生产规模下会疼

### 模式 4 — 错误分类没接到 Temporal retry policy

- 应用层分类好：`classifyLLMError`（`internal/usecase/agent/agent.go:419-470`）区分 timeout/429/内容过滤/context-length，`AgentError.Retryable` 语义正确（context-length = false、内容过滤 = false）。
- 但分类结果无人消费：activity 返回 `fmt.Errorf(...)` 包装，没有转 `temporal.NewApplicationError(err, type, nonRetryable)`，retry policy 无 `NonRetryableErrorTypes`。三个重试策略全是统一 1s→60s、3 次、无 jitter（`workflow.go:92-96`）。
- 后果：401、context-length、内容过滤等永久性错误被重试 3 次（浪费钱和 10 分钟时延）；429 固定 1s/2s/4s 退避、无 jitter —— 多 agent 共享限流时全量同时重试形成重试风暴。

**修复（已实现）**：
- [x] activity 把 `AgentError` 映射为 `temporal.NewApplicationError` 并设置 `NonRetryable()`（content-filter、context-length、4xx 鉴权类）—— `toActivityError`：非重试 `AgentError` → `NewNonRetryableApplicationError(errType=ErrorCode)`，全部 LLM/工具 activity 出口统一走它（`activity_error.go`）
- [x] `LLM_RATE_LIMIT` 配更长退避 + jitter 的 retry policy，或按错误类型走独立 retry policy —— `retryRateLimited`：LLM 调用内部对 429 指数退避（1s/2s + ≤100% jitter）额外重试 2 次，不占用 Temporal retry 次数；Temporal 侧保留最大尝试上限兜底（`activity_error.go`）

### 模式 8 — 零 search attributes、零 metrics

- `agentos/temporal` 全目录 0 命中 `SearchAttributes`/`UpsertSearchAttributes`/`MetricsHandler`（fiberprometheus 只覆盖 HTTP 面）。
- 可观测性靠应用层侧载：plan events（Postgres+Redis 双写）、conversation 事件流（outbox + Redis stream）、query handler（PlanStatus/ProcessStatus/RunStatus）。
- 缺：model / iteration count / last tool / token usage 等 search attributes；"卡在 waiting_input 的 workflow"不可检索；超 P95 时长告警无从谈起。

**修复（已实现）**：
- [x] workflow 设置自定义 search attributes（task type、iteration、last tool、model、token usage、waiting_input 标记）—— `search_attributes.go`：`goagent.run_id` / `goagent.lifecycle_state` / `goagent.model` / `goagent.iteration` / `goagent.last_tool`，每轮结束 + 进入 `waiting_input` + completed 时 upsert（`syncRunSearchAttributes`，marker 守护）；5 个启动位置（原生、流式、plan、process、orchestration）全部带上
- [x] 按文章建议告警超过预期 P95 时长的 workflow —— `FindStuckRuns` 操作工具：按 `WorkflowType + Running` 查询、`StartTime` 过滤超时阈值，返回卡住 workflow 列表，可接入告警/巡检（`search_attributes.go`）

### 模式 9 — claim-check 用对了，但对话状态仍全量进 workflow

- ✅ artifact 走 `ArtifactStore` ref（`PublishPlanArtifactsActivity:335-369`）；ledger 用 `LedgerDataRef`（URI/ArtifactID）；conversation 事件存 Postgres/Redis；设计文档明令 history 只存紧凑命令和引用。
- ⚠️ 原生 agent 路径：`messages []entity.Message` 全程携带在 workflow 状态里，每轮完整序列化进 `LLMStepActivity` 输入 payload（`workflow.go:317-322`）。长对话 + 大工具输出逼近 2MB activity 输入上限时不可恢复终止。
- `buildContinueAsNewInput`（`workflow.go:215-239`）里 `StateSizeBytes: 0` 硬编码 —— state-size 阈值永不触发，只能靠消息条数阈值兜底。
- 压缩器（`internal/repo/compressor/compressor.go`）解决的是模型上下文窗口，不是 workflow payload。

**修复（已实现）**：
- [x] 状态尺寸阈值用确定性估算（如序列化后字节数）真实计算 —— `estimateMessagesStateSizeBytes`（`json.Marshal` 长度，确定性），替换 `StateSizeBytes: 0` 硬编码，状态尺寸阈值生效（`workflow.go`）
- [x] 或把消息数组移出 workflow 状态、按 ref 引用（conversation 运行时已存 Postgres，天然可承担）—— claim-check：CAN 前 `SnapshotHistoryActivity` 把消息全量快照到 blob store（`agentfw-hist/<runID>/<round>`），`ContinuationPayload.HistoryRef` 只带引用；CAN 后 `LoadHistoryActivity` 恢复。无 blob store 时优雅降级（跳过快照、照旧传全量）。2 个新 activity 注册在 2 个 worker 位置（`registrar_default.go` + `workerkit.go`）

---

## 低危 / 合规项

### 模式 3 — 循环有界（合规，小瑕疵）

三层防线：agent 循环 `maxToolRounds = 10`；编排层 `maxRounds` 默认 1000 可配；plan 层 `MaxIterations`/`MaxExpansions`/`TimeoutSeconds`/`BudgetCents` 四重守卫。Continue-As-New 双份：PlanWorkflow 按 history events 数触发；AgentWorkflow 四阈值 + `MaxContinuations`（`continuation.go:47-69`）。

小瑕疵：`StateSizeBytes` 传 0，状态尺寸维度形同虚设 —— **已修复**（并入模式 9：`estimateMessagesStateSizeBytes` 真实计算，见上）。

### 模式 5 — 子 workflow 靠默认值（低危）

唯一子 workflow 是 `delegate_to_agent`（`delegate.go:79-91`）：未设 `ParentClosePolicy` → SDK 默认 TERMINATE（恰好是安全选项）；10 分钟 `WorkflowExecutionTimeout` 兜底。

缺口（已实现）：
- [x] 显式声明 `ParentClosePolicy`，不依赖隐式默认值 —— `REQUEST_CANCEL`（父关闭时子 workflow 优雅取消，非硬杀）
- [x] 设置 `WorkflowIDReusePolicy` —— `ALLOW_DUPLICATE_FAILED_ONLY`（重试子 workflow 只允许绑定到已失败的执行，绝不挂到运行中的同 ID 执行）
- [x] 设计取消时的补偿逻辑（REQUEST_CANCEL vs TERMINATE 的选择要显式化）—— 选择理由写入注释：子 agent 的 cancel 处理会停掉在途 LLM/工具调用，避免 TERMINATE 硬杀；`delegate.go:80-94` + `orchestration.go` 同策略

### 模式 1、10、11 — 架构约束全部做对（无修复项）

- **1**：4 个 workflow 中所有非确定性操作都在 activity；workflow 只做信号选择、状态机、CAN 决策。`AgentWorkflow`（`workflow.go:26-86`）每轮 LLM+工具都是独立 activity。注意点：PlanWorkflow 内部构造 CEL compiler（`plan_workflow.go:92-97`）——纯构造通常确定性，建议在注释里写明约束。
- **10**：无第三方 agent loop SDK 包进 activity；ReAct 循环由 Temporal 代码拥有；LangGraph 只作为外部 backend 被 plan 编排（符合文章推荐）。Bifrost 只是 LLM provider 客户端。
- **11**：工具输出转换（JSON 序列化、错误包装、`SecretRedactor` 脱敏、`SideEffectIsolationPolicy`、tier 授权）全部在 activity/usecase 层，无需注入 workflow 参数（文章认为这是最干净的方案）。workflow 侧 `RepairToolCallPairing`/`parseArgsJSON` 是状态纯函数，安全。

---

## 深入排查项：非持久化 goroutine 链路 —— 已闭环，非活跃风险

### 结论

`internal/usecase/agent/stream.go:64` 的 `go uc.executeStreamLoop(...)`（goroutine 起完整 agent 循环）**是死代码，非活跃生产路径**，不构成当前运行时风险。**已删除**（见下方清单勾选）。

### 证据链

1. **零调用方**：全仓库（含 examples/sdks/agentos）非测试代码中，`StreamExecutor` 接口、`UseCase.ExecuteStream`、`UseCase.ExecuteStreamSync`、`executeStreamLoop` 均无任何消费者。
2. **消费方消失于 commit `4883080`**（`feat(agentos): make rest runtime control plane primary`）——REST 运行时控制平面取代了旧流式执行器路径；更早的 `bb8cab9`/`379fd87` 是引入流式支持（当时有消费方）。
3. **生产流式路径是持久化的**：`TemporalStreamExecutor`（`internal/repo/persistent/stream_executor_temporal.go`）→ 启动 `StreamAgentWorkflow`（durable Temporal workflow，每轮 LLM/工具都是独立 activity）→ 活动写 EventStore → 控制器订阅读取。完全在 Temporal 持久化边界内。

### 死代码范围（待删除清单，随修复一起清理）

| 符号 | 位置 | 状态 |
|---|---|---|
| `StreamExecutor` 接口 | `internal/usecase/contracts.go:33-36` | ✅ 已删 |
| `UseCase.ExecuteStream` | `stream.go:18` | ✅ 已删 |
| `UseCase.ExecuteStreamSync` | `stream.go:118` | ✅ 已删 |
| `executeStreamLoop` | `stream.go:164` | ✅ 已删 |
| `MockStreamExecutor` | `mocks_usecase_test.go:235` | ✅ 已删 |
| `LLMStreamCall` | `stream.go:72` | ✅ 保留（`LLMStreamActivity` 使用） |
| `collectStreamChunks` / `emitToolCallFinishEvents` | `stream.go:235/321` | ✅ 保留（`LLMStreamCall` 使用） |

### 为什么仍然要删

非持久化循环模式（goroutine + writer 回调）还留在代码库里，是**维护性陷阱**：任何人重新接线 `StreamExecutor` 就会静默引入持久化漏洞（worker 崩溃 → 循环不可恢复、无重试、重复流事件）。删掉死代码让"流式只能在 Temporal 内跑"成为唯一选择。

## 修复优先级（全部完成 ✅）

| 优先级 | 动作 | 对应模式 | 状态 |
|---|---|---|---|
| P0 | LLM activity 加 `RecordHeartbeat` + 流事件序列恢复 | 2 | ✅ |
| P0 | HITL selector 加 timer + 升级/自动批准路径 | 6 | ✅ |
| P0 | 结构性变更引入 `workflow.GetVersion()`，pin 校验降级为防御层 | 7 | ✅ |
| P1 | `AgentError` → `temporal.NewApplicationError` 映射 + 429 专用带 jitter 的 retry | 4 | ✅ |
| P1 | 上 search attributes + 超时告警 | 8 | ✅ |
| P1 | 修 `StateSizeBytes` 硬编码 0，对话状态外移 | 9 | ✅ |
| P2 | 清理死代码（goroutine 流式执行器，已确认无消费者） | 维护性 | ✅ |
| P2 | 子 workflow 显式声明 ParentClosePolicy + WorkflowIDReusePolicy | 5 | ✅ |
| P0+ | Plan 审批门超时自动拒绝（`ApprovalTimeoutSeconds`） | 6 | ✅ |

---

## 部署前置条件：注册自定义 search attributes

模式 8 引入的 5 个自定义 search attributes **必须在集群上注册**，否则 workflow 的 `UpsertSearchAttributes` 会导致 workflow task 失败。部署前执行（类型必须匹配）：

```bash
temporal operator search-attribute create --name goagent.run_id --type Keyword
temporal operator search-attribute create --name goagent.lifecycle_state --type Keyword
temporal operator search-attribute create --name goagent.model --type Keyword
temporal operator search-attribute create --name goagent.iteration --type Int
temporal operator search-attribute create --name goagent.last_tool --type Keyword
```

注意：**没有**「在 dynamicconfig 里注册 SA」的机制——Temporal Server 源码中只有 dev-only 的 `system.forceSearchAttributesCacheRefreshOnRead`（缓存刷新，非注册），不存在注册用的 force 配置 key。未注册时行为：启动 workflow 的 `SearchAttributes` 会报错 → 需先注册再部署新代码。完整说明见 `internal/agentfw/orchestration/search_attributes.go` 头部注释。

**本仓库部署**：`docker-compose.dev.yml` 的 `temporal-create-namespace` admin 容器在每次 `docker compose up` 时执行 [`scripts/temporal/create-namespace.sh`](scripts/temporal/create-namespace.sh)，其中 `register_search_attributes` 段用官方 `temporal operator search-attribute create` 注册上述 5 个 SA（幂等：先 `list` 查重，缺失才创建）。integration-test 复用同一 compose 栈，同源生效。其他集群（非本 compose）用上面的 CLI 命令注册（SQL 后端 v1.19+ 需带 `--namespace`）。
