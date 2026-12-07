# 聪明的模型，可靠的系统：AgentOS 控制平面的视野与未来

> 定位：本项目的长期技术叙事。它不替代 [temporal-agentic-control-plane-deep-dive.md](temporal-agentic-control-plane-deep-dive.md)（原文拆解）、[temporal-failure-patterns-review.md](temporal-failure-patterns-review.md)（11 个失败模式审计）或 [architecture-task-roadmap.md](architecture-task-roadmap.md)（采纳路线图），而是把三者收敛成一句话：**智能由模型决定，可靠由系统决定；而系统可靠性必须在控制平面设计进去，不能事后打补丁。**
>
> 技术细节均可对照仓库源码验证；引用的标识符、文件路径和机制在写作时（2026-08）存在且通过测试。

## 一个不对称

Demo 里的 Agent 是一种**印象**；生产里的 Agent 是一份**承诺**。

Demo 里，LLM 规划、推理、调工具、交付，一气呵成，令人兴奋。生产里，同样的 Agent 会：LLM 超时、外部 API 短暂故障、两个 Agent 修改同一条记录、没有人知道它到底做了什么、LLM 账单一夜翻三倍、两个团队互相指责 bug 在对方代码里。

这不是模型能力不够。这是**两类性质完全不同的进步**：

- **认知能力**（cognition）随着模型变强而变强——这是模型厂商的事，一年一个台阶。
- **系统可靠性**（reliability）不会随模型变强而变强——它只会随系统设计而变强，而且每个台阶都要付工程师工时。

这个不对称是所有"Agent 生产化"问题的根源。我们可以等模型变得足够聪明；但我们不能等系统自己变得可靠。可靠是设计出来的。

那么问题来了：可靠性设计在哪个位置？

## 控制平面：把问题还原成工程问题

Temporal 的一篇博客把生产环境 Agent 的失控状态称为 **agent zoo（Agent 动物园）**：每个 Agent 单独看都精彩，合在一起是混乱。它提出的目标状态是 **agent orchestra（Agent 管弦乐团）**：由明确契约、统一编排、可追溯执行组成的整体。

"动物园"的根源不是模型不够好，而是五类分布式系统问题被不确定性推理放大了：

| 问题 | Agent 特有的放大因素 | 必须由系统承担 |
|---|---|---|
| 长时运行 | 对话、审批、观察周期可以跨天跨月 | 持久化等待、定时器、宕机恢复 |
| 外部副作用 | 模型会调付款、通知、改记录等工具 | 幂等键、超时、重试、补偿、审批 |
| 不确定决策 | 同一目标有不同的推理路径和置信度 | 策略门、预算、上下文与决策记录 |
| 多主体协作 | 多团队、多 Agent、多人同时参与 | 契约、隔离、授权、冲突控制 |
| 持续演进 | prompt、工具 schema、策略与流程都在变 | 版本兼容、可控迁移 |

一句话：**LLM 负责不确定的认知步骤，耐久工作流负责确定的生命周期与治理。** 这一层就是**控制平面**——它不承载数据与推理，只承载流程状态、命令、引用和决策。

GoAgent 对这句话有两点自己的回答，构成了它的技术立场：

### 第一点：控制平面与数据平面分离，且用 claim-check 守界

大 prompt、模型原始输出、工具 I/O、证据文档、搜索索引，都不该进工作流历史。历史是高价值审计材料，也会扩大数据访问面。因此：

- **控制平面**持有紧凑的状态、命令、引用和决策；
- **数据平面**持有大对象，以引用（claim-check）进入历史。

仓库里这条边界是贯穿性的：`LedgerDataRef`、`ArtifactRef` 都是引用而非内嵌；对话状态在 Continue-As-New 前由 `SnapshotHistoryActivity` 快照到 blob store（`agentfw-hist/<runID>/<round>`），`ContinuationPayload.HistoryRef` 只带引用，`LoadHistoryActivity` 恢复；状态尺寸用 `estimateMessagesStateSizeBytes`（`json.Marshal` 长度，确定性）真实计算，让历史有界的阈值真的生效，而不是硬编码 `0` 空转。

### 第二点：控制平面是引擎中立的——这是本项目区别于"Temporal 框架"的分水岭

Temporal 是成熟的耐久内核，但它不是唯一的内核。GoAgent 的公共契约（`agentos/core`、`agentos/control`、`agentos/process`、`agentos/platform`）**零 Temporal 依赖**，由 `scripts/check_import_boundary.sh`（`make check-import-boundary`）锁死；所有 Temporal 特性留在 `agentos/temporal` adapter 里。

这不是洁癖，是战略：

```text
领域系统（AiSOC、CodeAgent、CustomerOps……）
        │  只依赖公共契约，不依赖内核
        ▼
┌─────────────────────────────┐
│ Public AgentOS ports        │  ← 引擎中立：版本/可见性/审批机制语义
│  agentos/core               │     都不泄漏到这一层
│  agentos/control            │
│  agentos/process            │
│  agentos/platform           │
├─────────────────────────────┤
│ Default adapter             │  ← 可替换：Temporal 今天，别的内核明天
│  agentos/temporal           │
└─────────────────────────────┘
        │  通过 backend 契约
        ▼
native · LangGraph · OpenCode · HTTP · gRPC · temporal_external
```

模型在换（按月），内核在换（按年），backend 在换（按项目）。**能存活的只有契约。** 这是把"Agent orchestra"里的乐谱与乐器分开：乐谱（公共契约）不变，乐器（模型、内核、backend）可以换。

跨 backend 的协作契约由 `CapabilityCatalog` 承担——粗粒度能力契约（`CapabilityRun`、`CapabilityRunBatch`），而不是把 `CapabilityRunBatch` 展开成几千个计划节点。粒度边界本身也是一种治理：粗粒度编排，细粒度留给后端自己。

## 治理的载体是账本，不是记忆

"治理不能只靠 prompt 提醒模型不要做错"——这句话是对的方向，但要落地成机制。GoAgent 的答案是：**治理是一等公民的建模，而不是运行时检查。**

### Governed Action：完整的动作生命周期

`agentos/process/action.go` 的 `GovernedActionSpec` 把一个动作从请求到补偿建模为可审计的对象：

```go
type GovernedActionSpec struct {
    ActionID         string
    IdempotencyKey   string
    Kind             ActionKind      // 应用自定义，AgentOS 不拥有领域名词
    DryRunRequired   bool
    ApprovalRequired bool
    Risk             ActionRiskAssessment // 等级 + 理由 + 证据引用
    InputRefs        []LedgerDataRef
    CompensationRef  *LedgerDataRef
    ...
}
```

dry-run → 风险评估 → 审批 → 执行 → 取消 → 补偿，全生命周期都有状态投影。风险、审批、执行的证据是**引用**而不是内嵌，审计者能重建"谁、何时、按什么策略、为何执行了什么动作"，但敏感原文不进入核心状态。

### Plan 审批门：从二元开关到可审计业务对象

计划层的审批曾经只是 `blocked → approved` 的二元迁移，没有审批人、依据、策略版本、过期时间。现在的 `RunPlanStatus.Approval` 是完整的门：

- **`PlanApprovalGate`** 在计划进入 blocked 时快照：门覆盖的精确节点引用（`NodeIDs`）、风险理由、**策略版本指纹**（`PlanApprovalPolicyVersion`，policy + 节点集合的确定性指纹）、过期时间（由 `ApprovalTimeoutSeconds` 推导）；
- **`PlanApprovalDecision`** 记录 approved/actor/理由/策略版本/decided-at，对齐 `ActionApprovalDecision` 的形状；
- **重规划失效**：拓扑扩张（PlanDelta）把已决的门置为 `stale`——旧批准对新区块不再生效，决策校验对 stale/已决的门报 `ErrInvalidSignal`。审批与精确动作绑定，模型重新规划后旧批准自动失效，这正是深拆文档点名的坑；
- **审计落账**：blocked/approved/rejected 的 ledger 事件完整记录 gate 与 decision；幂等身份纳入 approval 字段——不同 actor/理由产生不同幂等键。

门的状态机有四种：`pending / approved / rejected / stale`。`stale` 的存在本身就是一种设计声明：**计划变了，批准就过期了。**

### 失败模式不是纸面检查

对照 Xgrid《11 Production Failure Patterns》的审计（见 failure-patterns-review）把上述原则变成代码时，有几处是真正的"生产必炸点"：

- **无 heartbeat 的长 LLM 调用 = 重复扣费**。修复是给 4 个 LLM/工具 activity 加 `RecordHeartbeat`（`startHeartbeatLoop`），并把**最后已写事件序列**放进 heartbeat——流活动中途 worker 崩溃被重试时，从最后持久化序号恢复，已写 delta 不重写、不重复计费。`HeartbeatTimeout 30s`、周期 15s，与模型 P95 时延对齐。
- **错误分类接上 retry policy**。应用层早把 context-length、内容过滤、4xx 鉴权类判为不可重试，但分类结果没人消费，全被统一 1s→60s、3 次的策略重试。修复：`toActivityError` 把不可重试 `AgentError` 映射为 `NewNonRetryableApplicationError`；429 走独立内部指数退避（1s/2s + ≤100% jitter），不占用 Temporal 重试次数，多 Agent 共享限流时不形成重试风暴。
- **HITL 无限等待**。`waitForUserMessage` 曾经 `for !received { selector.Select(ctx) }`——用户不回，workflow 永远停在 `waiting_input`。修复：selector 加 `workflow.NewTimer`，`waitOutcome = received / cancelled / timedout`；计划审批门配 `ApprovalTimeoutSeconds`，超时自动拒绝（稳定原因串），时钟锚在 `BlockedAt`（进 blocked 置位、离开清除），随状态快照跨 Continue-As-New 存活。**无人响应的默认动作是显式的，不是靠运气。**

- **幂等贯穿，且诚实标注语义**。at-least-once ≠ exactly-once：全仓 spec 强制 `IdempotencyKey`；审批超时自动拒绝后，迟到的 approve 因状态非 blocked 报 `ErrInvalidSignal`；迟到的用户输入落入下一轮消息流。下游 API 是否只执行一次，仍要业务侧按 RunID 去重——Temporal 不承诺 exactly-once，我们也不假装它承诺。

## 长运行：版本与历史的战争

"Workflow 可以跑几个月"这句话的真实含义是：**它能持久化等待和恢复，不意味着单次历史可以无限增长**。控制平面必须同时打赢两场仗。

### 版本兼容：在跑道还在降落时升级

改动 Workflow 控制流（调度顺序、计时器、Signal 处理、状态机分支）会破坏重放确定性。仓库的答案是 `workflow.GetVersion` marker——旧执行重放旧分支，新执行走新分支。当前有 6 个 marker 在役：

```text
agentos/temporal:  planSearchAttributesVersionMarker
                   processContinueAsNewVersionMarker
                   processSearchAttributesVersionMarker
internal/agentfw:  awaitInputTimeoutVersionMarker
                   searchAttributesVersionMarker
                   historyRefVersionMarker
```

版本 pin 的严格相等校验被降级为**兼容窗口（±1）的防御层**——不再是唯一机制，而是最后防线。设计原则：**只有需要丢弃旧历史时才 bump 类型名；可迁移的结构性变更一律走 marker。**

### 历史有界：让长循环不撑爆历史

四个 workflow（PlanWorkflow、ProcessWorkflow、AgentWorkflow、StreamAgentWorkflow）全部有 Continue-As-New 机制：

- **PlanWorkflow** 按历史事件数触发；
- **AgentWorkflow** 四阈值 + `MaxContinuations`；
- **ProcessWorkflow** 双阈值——主动 `ContinueAsNewEvents` 优先于上限 `MaxHistoryEvents`，验证保证前者 ≤ 后者；`continuedProcessWorkflowInput` 携带 `ContinuationCount` + **已计算的 FireAt/Fired 定时器状态**，避免 after_seconds 计时器跨 CAN 漂移。

`GetVersion` 与 CAN 在这里合流成一个残酷的工程事实：**兼容性是一种每新增一个 marker 都要维护的东西，历史边界是一种每新增一个 workflow 都要重新设计的东西。** 它们是长运行 Agent 的税，不是可选项。

## 可观察、可解释、可运营

"Agent 实际做了什么"由 Workflow history 回答；"为什么"需要额外设计；"现在有没有卡住的"需要检索。三者是不同的机制。

### 检索：search attributes 动态 upsert

5 个注册的 search attribute：`goagent.run_id` / `goagent.lifecycle_state` / `goagent.model` / `goagent.iteration` / `goagent.last_tool`。plan/process workflow 的生命周期 upsert 由 `lifecycleSearchAttributeSync` 承担：

```go
func (s *lifecycleSearchAttributeSync) sync(ctx workflow.Context, lifecycle string) {
    if lifecycle == s.lastSynced { return }          // 变化检测，避免 no-op 污染历史
    syncLifecycleSearchAttributes(ctx, s.enabled, s.runID, lifecycle)
    s.lastSynced = lifecycle
}
```

两个关键设计：**变化检测**（只有 lifecycle 迁移才 upsert，signal-only 迭代不产生历史事件）；**best-effort**（upsert 失败仅 Warn，绝不 fail run）。三者都由 `GetVersion` marker 守护——marker 之前启动的执行重放时不含这些调用。

一条查询横跨两类执行：

```bash
temporal workflow list -q "goagent.run_id='plan-<id>' AND goagent.lifecycle_state='blocked'"
```

`FindStuckRuns` 操作工具按 `WorkflowType + Running` 查询、`StartTime` 过滤超时阈值，返回卡住 workflow 列表，可直接接入告警/巡检。

**诚实的部署前置条件**：自定义 SA 必须在集群上注册，否则 `UpsertSearchAttributes` 会让 workflow task 失败。`scripts/temporal/create-namespace.sh` 每次 `docker compose up` 幂等注册这 5 个 key（先 `list` 查重，缺失才创建）。这不是可以忽略的运维细节——可观测性是基础设施，而基础设施要显式创建。

### 解释：账本 + 投影，不靠高频 Query

`LedgerRuntime` 记录决策、证据引用、动作引用、prompt/response 引用、actor、时间戳与理由；`ProjectionRuntime` 为 REST、MCP、UI、操作员从**持久投影**读模型——而不是高频 Workflow Query。`/v1/agentos/plans/{plan_id}/audits` 查询持久化审计记录。SSE 只是叠在耐久事件历史之上的实时传输层，不是数据源本身。

### 运营闭环的一个具体例子

把上面几块拼起来，就是一个完整的闭环：审批门超时 → 自动拒绝 → 状态迁移 `blocked → rejected` → `lifecycleSync.sync` upsert → 运维通过 search attribute 检索到 → 审计端点回看 gate 与 decision。**治理、持久化、可观测在一个模型里连通，而不是三段独立的胶水代码。**

## 未来展望

前面的章节是"现在"。下面是我对这个项目长期走向的判断——有明确的技术路径，也有可以争论的方向。

### 1. 引擎中立是一条会复利的长线差异

模型按月换，backend 按项目换，内核按年换。当前值钱的是"多个 backend 接入同一个治理生命周期"；未来值钱的是**契约的稳定性**——任何新模型、新内核、新 backend 都只需写一个 adapter，就能获得审批、幂等、审计、版本、可观测的全部能力。`P1-7` 对 `nexus-rpc` 死依赖的处置就是这个判断的具体化：跨团队契约留在 `CapabilityCatalog` 层（引擎中立），Nexus 只作为 `temporal_external` adapter 的可选增强，不进公共 API。**用 Temporal 的能力，不背 Temporal 的语义。**

### 2. 治理从"审批"走向"审计闭环"

审批门已经是可审计对象。下一步是让**整个决策链**可重建而不暴露原文：prompt/工具 I/O 的受控引用、策略版本、actor、decided-at 全部落账本，审计者能回答"按哪一版策略、基于哪些证据、谁批准了什么动作"，但敏感数据不出投影。这是一个合规产品（而非合规 demo）的分水岭。

### 3. 可观测性从"状态检索"走向"运营闭环"

`FindStuckRuns` + 超时自动拒绝已经证明了一条路线：**把运营发现变成自动处置**。方向是更多的自愈路径——卡住检测驱动升级、预算越界驱动受控降级、错误分类驱动不可重试。目标不是"没有 Agent 卡住"，而是"卡住是一个被检索到、被解释、被处置的事件"。

### 4. 四种 Agent 形态是应用层模式，不是内核名词

对话型（conversation）已经在控制平面之上；事件流型、环境型（ambient/DAPER）**不应该进 core**——冷却时间、去重窗口、升级阈值是领域策略，不是 OS 原语。它们会在参考发行版落地：`examples/aisoc` 把 `alert → ResourceRef`、`case → Spec`、`investigation → RunPlan`、`response → GovernedAction`、`hunt → Workset`，反向校验 core 不外溢领域名词。**core 保持名词自由的克制，是它能被多个领域复用的前提。**

### 5. 简单运行不背治理包袱

控制平面不等于官僚层。Mode 1（REST）/Mode 2（库嵌入）/Mode 3（纯类型）三个消费层次里，简单 run 不强制挂审批/审计/投影——**治理随风险伸缩，而不是默认全开**。一个内部工具和一个金融操作共享同一个内核，但拥有不同的治理成本。这保证"control plane"不会被当成"enterprise bloat"。

### 6. 版本化部署的现实路径

官方 Worker Versioning 要求 blue-green/rainbow（滚动部署不兼容）、go-sdk ≥ 1.35（当前 sdk v1.31.0）。自托管单 binary 的务实中间态 = 版本常量兼容窗口 + 全面 `GetVersion`（`P1-5`）。**在迁移成本高于收益时，不迁移也是一种经过论证的工程决策**——但它必须被写下来，而不是默认发生。

## 收束

回到开头那个不对称。模型会继续变聪明——这是别人的曲线。我们能控制的是另一条曲线：**系统可靠性随设计而变强。** 而可靠性设计的落点，不是模型调用里多加一个 prompt，而是在模型输出与真实副作用之间，建立一套不可绕过的流程边界：持久化等待、幂等、审批、预算、版本、审计、可观测——全部作为一等公民建模，全部引擎中立。

"管弦乐团"这个比喻的真正含义，不是"把 Agent 排整齐"。是：**乐谱（契约）不变，乐器（模型、内核、backend）随时代更换，乐团照常演奏。** AgentOS 就是那份乐谱，控制平面是指挥，模型与内核是可以替换的演奏者。

聪明的模型负责乐章；可靠的系统负责把它演奏完。

---

### 延伸阅读

- [Temporal 控制平面深拆](temporal-agentic-control-plane-deep-dive.md) —— 原文论证的工程化还原
- [11 个失败模式对照评审](temporal-failure-patterns-review.md) —— 每条原则对应的代码证据与修复
- [架构任务路线图](architecture-task-roadmap.md) —— 采纳/防御/不采纳的决策与任务清单
