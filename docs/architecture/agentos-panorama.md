# AgentOS 全景：终态架构与数据流定案

> 定位：**本文是组件选型与数据流的最终裁定**。凡与本文冲突的早期表述以本文为准；
> 事件骨干的操作细节（stream/subject 命名、shard 规则、保留、复制）见从属文档
> [`nats-event-backbone.md`](nats-event-backbone.md)。
> 立场：不为 MVP 妥协，不做阶段性架构；允许的只有**施工顺序**，不允许的是**终态分歧**。

---

## 0. 项目定位（一切裁定的出发点）

GoAgent 是 **AgentOS 的参考实现**：Agent Control Plane + Durable Process Platform。

两个公共面：

1. **控制面**——起停、控制、观测、组合各 backend 拥有的 agent run（native、HTTP、gRPC、
   temporal_external、DSH、LangGraph 等）。
2. **耐久流程平台**——resource / process / ledger / governed action / batch / projection
   等**通用原语**。领域系统（AiSOC、DevOps 城、CodeAgent 城）在这些原语上构建，
   **不把自己的业务名词带进 core**。

四条宪法（来自 `architecture-task-roadmap.md` §三，已被测试锁定或必须继续锁定）：

- `agentos/core|control|process` **零 Temporal import**（`import_boundary_test.go` 已锁）。
  Temporal 只是 `agentos/temporal` adapter。
- 引擎语义（workflow id 形态、SearchAttributes、GetVersion）**不进公共契约**。
  传输语义同理：日志实现（NATS/Kafka）的细节不进公共契约。
- 治理不强制：control 层保持轻，简单 run（Mode 1/2/3）不强制挂审批/审计/投影。
- 多城是**对等部署互发事实**，不是单体多租户。

---

## 1. 组件定案表

**进 = 参考实现内建并接线。出 = 不进代码，属于部署平面或使用方。**

| 组件 | 裁定 | 角色 | 绝不 | 备注 |
|---|---|---|---|---|
| **Temporal**（server 1.32，Postgres 持久化） | **进** | 控制面真相：workflow 状态机、定时器、重试、信号、补偿 | 大 payload、数据搬运、跨城扇出、当消息总线 | 只在 `agentos/temporal` adapter 出现 |
| **NATS JetStream**（单二进制，Go） | **进** | 高速公路：磁盘持久、**按时间保留**、可重放的事实日志；**发布端可按业务 ID 去重**；Mirror/Source 做跨 cell 复制 | 当真相源、当 workflow 状态、直接推浏览器、承载 UI 字节 | 客户端 `nats.go`；at-least-once + 显式 ack。选型实测见 §7.10 |
| **Redpanda / Kafka** | **出（迁移中移除）** | — | — | 语义等价物，但成本高一个数量级且生态收益在本 roster 下为零（§7.10）。**仅当 CDC 或 Kafka 世界互通成为硬需求时翻回** |
| **PostgreSQL** | **进** | 仓库：业务真相、读模型、outbox 表、审计、artifact 元数据；兼作 Temporal 持久化 | 高频流式写入（逐 token） | 唯一真相源 |
| **Redis**（7） | **进（收窄）** | 工作态：幂等去重（`event_dedupe`）、缓存、锁/限流的**允许位**、**Centrifugo 的 engine** | 当真相、当 WAL、当事实流 | WAL 职责整体删除，无补位 |
| **Centrifugo**（v6，`engine=redis`） | **进** | 广告牌：websocket/SSE 连接管理与实时推送；自带 7 种 async consumer（PG outbox / Kafka / **NATS JetStream** / Redis Stream / PubSub / SQS / Service Bus） | 持久、重放、顺序保证 | UI 时间线的**唯一投递者**。**禁止把它的 broker 换成 nats**：v6 的 nats broker 是 at-most-once 且不提供 history（§7.9） |
| **Nexus**（temporal nexus endpoint） | **进** | 桥：跨城**操作**（有承诺的 request/response） | 批量事件搬运、存储 | `agentos/nexusapi` 四操作已建 |
| **S3 / 对象存储**（local 起步，S3 生产） | **进** | 大件字节：artifact、prompt 快照 | 进 Postgres 的行 | Postgres 只存 metadata + 引用（claim-check） |
| **pgvector** | **进（派生）** | 语义记忆 / RAG 索引 | 当真相 | 永可从 Postgres+S3 重建；规模不够再换 Qdrant |
| **OpenSearch / ES**（Temporal visibility） | **出（部署可选）** | 运维检索 | — | 标准 visibility 先用 Postgres |
| **Debezium / Kafka Connect** | **出** | — | — | 它是"生产者写信封"的中继，但只通往 Kafka 世界，且要求 outbox 行自带 payload（我们走 claim-check）。排除理由见 §7.1 |
| **Schema Registry** | **出** | — | — | 契约以**代码内版本化 envelope** 承担；升级路径保留 |
| **Flink / Spark** | **出** | — | — | 无连续窗口/CEP 需求；consumer + 定期重建足够 |
| **OPA / Cedar 服务** | **出（port 保留）** | 策略**决策是 port**（已有 GovernedAction、PlanPolicy、CapabilityCatalog） | 引擎进 core | 部署平面自选引擎 |
| **MCP Gateway** | **出（port 保留）** | 工具收口走 ToolExecutor port + native backend 的 MCP 支持 | 独立网关进 core | 使用方自行加网关 |
| **Keycloak / OIDC** | **出（边缘平面）** | 用户/租户身份 | — | core 从请求头取已验证身份 |
| **Vault / KMS / SPIFFE** | **出（部署平面）** | 密钥与工作负载身份 | — | 配置经环境注入 |
| **Eval Runner / FinOps / SIEM** | **出** | 参考发行版或使用方平面 | — | 不进 AgentOS core |

**日志问题的最终回答**：需要一条**日志**（不是队列、不是缓存），因为多城要"各自 offset、
各自重放"。选 **NATS JetStream** 而非 Kafka：功能性等价（磁盘持久、按时间保留、消费组独立
进度、显式 ack），而运维重量低一个数量级、跨 cell 复制是一等公民、发布端可去重。
判据与实测见 §7.10。

> 本表是**裁定**（终态应有什么），落地进度以 §6 为准；当前"已裁定但未施工"的只剩
> pgvector（§6.9）。核验中发现的其余问题（cell 硬隔离、消费侧 poison 终局、回填
> runbook、Nexus peer 寻址、DSH 事实丢失、claim-check 等）连同解决方案与优先级，
> 见 [`agentos-open-issues.md`](agentos-open-issues.md)——那些是**提案**，定案后再并入本文。

---

## 2. 平面与全景图

```text
                                 ┌──────────────────────────────┐
                                 │  Town A (AiSOC)   Town B (DevOps) …
                                 │  各自完整部署一套 AgentOS
                                 └──────────────────────────────┘
     互发事实 = NATS JetStream（Mirror 只读副本 / Source 聚合；各城自己的 consumer 进度）
     互调操作 = Nexus endpoint（有承诺，跨命名空间）

┌─────────────────────────────────────────────────────────────────────────┐
│ EDGE 平面  REST / gRPC / SSE 入口；OIDC 身份；不暴露 Temporal             │
└───────────────┬─────────────────────────────────────────────────────────┘
                │ 控制面 runtime（StartRun / Signal / Control / 审批）
                v
┌─────────────────────────────────────────────────────────────────────────┐
│ CONTROL 平面  Temporal + workers（按 task queue 分：plan/process/        │
│ native-llm/native-tool/stream/nexus）                                    │
│   activity 只做：算事实 → 一个事务写 Postgres → UI 字节投 Centrifugo      │
└───┬────────────────┬───────────────────────┬────────────────────────────┘
    │ 同一事务        │ 直投 API（无 Postgres） │ claim-check 引用
    v                v                        v
┌────────────┐  ┌──────────────────┐  ┌──────────────┐  ┌───────────────┐
│ BUSINESS   │  │ FACT 平面        │  │ LIVE 平面    │  │ ARTIFACT 平面 │
│ Postgres   │  │ NATS JetStream   │  │ Centrifugo   │  │ S3/local      │
│ 真相+读模型 │  │ subject=         │  │ (engine=     │  │ 大件字节       │
│ + outbox   │  │ 域.分片.实体键    │  │  redis)      │  │ + 元数据在 PG  │
│            │  │ drainer 投放     │  │ → 浏览器/SSE │  │               │
└─────┬──────┘  └───┬──────────┬───┘  └──────────────┘  └───────┬───────┘
      │             │          │                                │
      │      投影 consumer      └────── 友城 consumer ───────────┘
      │      (分片订阅)              (各自进度/重放)
      v             v                           v
┌─────────────────────────────────────────────────────────────────────────┐
│ 派生层：读模型表 / pgvector 记忆索引 / 各友城自己的库                     │
└─────────────────────────────────────────────────────────────────────────┘
   WORKING 平面 Redis：幂等去重、缓存、锁/限流位、Centrifugo 的 engine
   （不在图上，因为它不承载任何真相，丢了可重建）
   注意：UI 字节（delta）**不经过 FACT 平面**；两条通道在 activity 处分流。
```

**身份贯穿律（一条键走全系统）**：

```
实体键 run_id ──> outbox 行归属
             ──> subject 的实体段（域.分片.实体键）──> 分片内有序
             ──> workflow ID 后缀（agentos-run-supervisor-<runID>）
事件幂等令牌 = envelope.event_id
   ├─ 同时作为 JetStream 的 Nats-Msg-Id：broker 在 dupe window 内拒绝重复存储
   └─ 生产者签发，跨重放/跨集群不变（不是日志序号）
```

---

## 3. 七条数据流（定案）

### A. 控制进入（本地）
```
Client → EDGE(OIDC JWT + Idempotency-Key) → 控制面 runtime
       → Temporal StartWorkflow（workflow_id = 实体键派生，幂等键贯穿）
```
REST/gRPC 控制走这条；**跨城控制走 F（Nexus）**；友城事实触发走 E。
三条入口最终都收敛到同一个 workflow 定位律（实体键）。

### B. 事实发布（log-first 主环，已定案）
```
activity ──(一个 Postgres 事务)──> 业务状态行 + outbox 行
         ──> drainer（租约式领取，DELETE 即完成）
         ──> JetStream 发布（Nats-Msg-Id = event_id，同步等 PubAck）
```
- outbox 行是 claim-check：只存身份，不复制 payload。
- **没有 dual write**：唯一持久写入目标是 Postgres；日志是它的派生投递。
- **发布确认后才 DELETE**：JetStream 的同步发布返回 `PubAck`，语义上等价于 Kafka 的
  `ProduceSync`；崩溃在"已发布、未 DELETE"之间时重投，由 `Nats-Msg-Id` + dupe window 兜住
  （窗口外仍需消费者幂等，见 §4）。
- 顺序：领取按 (available_at, 实体键, 序号)，同实体按键有序。

### C. 实时时间线（UI）——与事实通道分开
```
所有 AG-UI 事件（delta + 边界）──> Centrifugo API（异步、按写序、fail-open）
                                        └─> 浏览器/SSE

同一批边界/里程碑 ──(与状态同一事务)──> 领域 outbox ──> drainer ──> 日志 ──> 投影/友城
```
- **UI 字节不上日志**：delta 是 UI 字节，不是事实。Centrifugo 的 API 就是为它设计的，
  加一条 broker 往返只是给"投递"这个动作多付一次存储与延迟。
- **事实走日志**：里程碑描述状态，事务性（Postgres 状态 + outbox 同一事务）→ 投影/友城/审计。
- **写入方直投 Centrifugo 不是双写**：Centrifugo 不是存储，它没有"第二份真相"。
  log-first 约束的对象是**事实**；UI 字节本来就没有真相可写。
- 浏览器重连：Centrifugo history 覆盖短窗口（现配置 100 条 / 300s），更长的追赶走读模型
  （已完成的消息内容），不是重放 delta。**跨城镜像得到的是事实级视图，不是逐字动画。**
- 若将来要求"里程碑对浏览器不可丢"，升级路径是 Centrifugo 自带的 **PG outbox consumer**：
  在同一事务里多写一行 `centrifugo_outbox`（低频率、量级可忽略），由它保证投递。
  这是配置 + 一张表，不是新代码（见 §7.6）。

### D. 投影（读模型）
```
JetStream ──(分片订阅 + 显式 ack)──> 归约 → Postgres 读模型表
```
- 幂等键 `(实体键, 事件序)`；**ack 只在读模型落库之后**。
- 读模型**永可重建**：删表 → 重建 consumer（`DeliverPolicy: ByStartTime`）→ 重放。

### E. 跨城事实反应（ingress 桥）
```
友城 fact → subject 订阅 → temporalrouter → SignalWithStart(
    workflow_id = 实体键派生, input.token = event_id, USE_EXISTING)
```
- 重复容忍而非重复不可能：Temporal 收下才 ack，崩溃间隙重投，靠 event_id 去重。
- 一次调用即"不存在则启动、存在则投信号"，两半不会在崩溃中拆散。
- 宿主落点：`internal/app/agentos_ingress.go`（参考实现进程内）。路由表来自部署配置
  `AGENTFW_INGRESS_ROUTES_JSON`（domain / type / workflow_type / signal_name），桥按路由表
  推导**要消费哪些域**，每域一个分片感知的 durable consumer + 一个 `temporalrouter` 循环；
  零路由则不启动——因为空路由表的 consumer 会把读到的每条事实都当"未匹配"ack 掉，之后补
  路由就再也看不到那些事实了。consumer 名由「前缀 + 域 + 分片组」派生，两个进程不可能
  误共享一个 consumer（共享会让一个分片的事实被两个进程轮转处理，破坏键内有序）。
- 友城事实怎么到本城：`scripts/nats/create-cell-links.sh`（Mirror 只读副本 / Source 聚合，
  跨 server 用 leafnode + JetStream domain），实测与坑见 `nats-event-backbone.md` §6。

### F. 跨城操作（durable promise）
```
Town A workflow → Nexus endpoint → Town B run/signal/control/status → 结果承诺
```
事实（陈述）走 E；操作（祈使）走 F。**`commands` 流仅保留给无 Nexus 路径的调用方**。

- **寻址**：endpoint 名是命名空间范围内的，所以"调哪个城"是部署配置：`AGENTFW_NEXUS_PEERS_JSON`
  把友城映射到它的 Nexus endpoint（`{"townb":"agentos-townb"}`），计划节点用 `peer` 声明自己在
  哪个城跑，不声明就用本部署的 endpoint（`AGENTFW_TEMPORAL_NEXUS_ENDPOINT`）。映射随
  workflow input 传入（确定性），**计划启动时就校验**：节点点名了一个没有映射的友城 → 计划
  直接失败，而不是跑到一半才发现；计划扩展（delta）新增的节点在派发时同样会拒绝未映射的
  peer——宁可不动，也不把节点跑错城。
- 顺带修掉一个潜在配置缺陷：plan 调用方此前没有把 `AGENTFW_TEMPORAL_NEXUS_ENDPOINT` 传给
  运行时，一直用框架默认值；把该 env 改成非默认值的部署会让所有计划节点调错 endpoint。
  现在调用方与本部署注册的 endpoint 一致。

### G. 记忆 / 检索（派生）
```
run 时间线事实（含已完成消息正文）+ S3 分块 → 嵌入管线 → pgvector → run 期检索
```
输入就是事实日志本身：`TEXT_MESSAGE_END` 事实带累计正文（与 `TOOL_CALL_RESULT`
带全量结果对称），超限走 claim-check；对话续跑的分块快照在 S3。不再有独立的
"消息表"——记忆平面消费同一个事实源，禁止第二事实源。
索引可重建；不 rebuild 的索引不是索引，是新真相——禁止。

---

## 4. 日志形态：streams / subjects / 信封（定案）

**粒度**：按**实体域**分 **stream**（不按事件类型分）。理由：投影与友城需要"单个实体的事实
全序"，按类型分会丢失跨类型顺序。

**分片写进 subject**：JetStream 的并行单位是"一个 consumer + N 个 worker"，而 worker 之间
**不保序**（官方文档明说：worker pool 分摊负载、共享一个 position）。要"键内有序 + 并行"，
必须自己分片——把分片号放进 subject，每个分片一个 consumer：

```
subject = <prefix>.<domain>.<shard>.<entity_id>
shard   = hash(entity_id) % SHARDS          # SHARDS 默认 16，一次定死
例：agentos.run.timeline.7.4f2c…-run-id
```

| Stream（=一个域） | subject 前缀 | 保留（MaxAge） |
|---|---|---|
| `AGENTOS_RUN_TIMELINE` | `agentos.run.timeline.>` | 天级 |
| `AGENTOS_PLAN_EVENTS` | `agentos.plan.events.>` | 天级 |
| `AGENTOS_CONVERSATION_EVENTS` | `agentos.conversation.events.>` | 天级 |
| `AGENTOS_COMMANDS` | `agentos.commands.>` | 短 |
| `AGENTOS_DLQ` | `agentos.dlq.>` | 月级 |

- 消费方按 `agentos.<domain>.<shard>.>` 过滤，**一个 consumer 可以接管多个分片**
  （因此分片数（16）与消费者数解耦：4 个消费者各管 4 片，日后加到 8 个各管 2 片，
  **不需要重映射**——这是比 Kafka 改分区数更好的地方）。
- 逐 token delta **不进任何 stream**：它是 UI 字节，走 Centrifugo 通道（§3C）。
- DLQ 在**发布路径**：drainer 的发布失败预算耗尽后把记录投到 `agentos.dlq.<域>`（不改 broker
  配置）。消费侧由**消费者按策略**决定：默认 `PoisonRetry`（投影用——把"落库暂时不可用"
  的事实 park 掉等于让投影永久少一行，这是事实路径唯一不能犯的错）；ingress 桥用
  `PoisonDeadLetter`，把耗尽投递预算的记录投到 `agentos.dlq.<域>` 再 ack（它的失败属于
  Temporal 或记录本身，记录在日志与 DLQ 里都还在）。两类真实失败里的"读不懂该域的事实"
  仍然是跳过并 ack，留给读得懂的消费者。

**信封（跨城契约，代码内版本化）**：

```jsonc
{
  "event_id":   "uuid",            // 幂等令牌；同时是 Nats-Msg-Id（broker 去重）
  "event_type": "agentos.run.completed",
  "occurred_at": "ts",
  "entity":     { "kind": "run", "id": "…" },   // = subject 的实体段 = workflow 锚
  "tenant":     { "account_id": "…", "project_id": "…" },
  "payload":    { … } | { "ref": "s3://…" },     // 超限走 claim-check
  "trace_id":   "…",
  "schema":     1
}
```

**投递保证的准确表述**：at-least-once。`Nats-Msg-Id` 去重只在 **dupe window 内**有效
（默认 2m），窗口外的重投仍会重复 → **消费者必须按 `(entity, seq)` 幂等**。不得表述为
exactly-once。治理字段（policy/cost/versions）不进通用信封——属于需要它们的域自己的
payload。**无 envelope 的事件不上日志。**

---

## 5. 删除清单（终态不含）

| 删除 | 理由 | 状态 |
|---|---|---|
| `internal/repo/pipeline`（Redis WAL + BatchWorker + Redis DLQ） | log-first 下"先缓冲后落库"的解耦不存在：Postgres 写就是那次写。**无补位组件** | ✅ 已删；正文随「消息完成」事实走 |
| 逐 token 写任何持久存储 | Postgres 禁高频流式：delta 只走 Centrifugo API | ✅ 已锁：写入方只把 `IsMilestone` 的事实落库（`streamadapter.MilestoneRecorder`） |
| **自研 push 网关**（`internal/repo/stream/kafka/gateway.go`） | Centrifugo v6 自带 async consumer，功能重合（换回条件见 §7.8） | ✅ 已删 |
| **Kafka 客户端与适配层**（`pkg/kafka`、`internal/repo/stream/kafka`） | 由传输中立的 `pkg/eventlog` port + `eventlog/nats` adapter 取代（§6 第 1 步先做 port） | ✅ 已删 |
| UI 字节上事实日志 | 日志承载事实；UI 字节是另一条通道，见 §3C | ✅ 已锁：drainer 只注册 conversation + run timeline 两个事实域 |
| `run.milestones` 语义的独立流 | 粒度是消费者的选择，不是流的职责——投影订阅同一 stream 自行过滤 | ✅ 未建独立流；投影按 `IsMilestone` 自行过滤 |
| 双写/镜像层 | 唯一持久写入目标是 Postgres + 派生投递 | ✅ 未建；里程碑只有"Postgres + outbox 同事务"这一份写入 |

判据：**每条删除都先过对等验证（同一批事实，两条路径产出相同的 Postgres 行），
再切默认，再删旧路径。**

已完成的对等验证：

- **投影切日志**：同一批事实分别走旧路径（搭 Centrifugo 便车的 projector）与新路径
  （`MilestoneRecorder` 在写入方落库），产出 **8 行完全相同**的里程碑行；只有序号分配
  不同（旧的用 bus offset，新的用每 run 稠密序数），随后删除旧路径。
- **WAL 删除**：旧路径是"幽灵写"——条目只进 Redis，从不 flush 到 Postgres，
  对等验证等价于"两条路径都产出 0 行"，故删除不丢任何既有能力。

---

## 6. 施工顺序（顺序，非分期架构；每步产物都是终态构件）

状态：✅ 已落地并接线 ｜ 🔶 构件已在、宿主未接线 ｜ ⬜ 未施工

1. ✅ **传输中立的事件日志 port**：`pkg/eventlog`（`Record`/`ConsumedRecord`/`Batch`/
   `Reader`/`Publisher` + `Envelope`），drainer / 投影 / router 都只依赖 port。
   **这一步与选型无关，且是后面一切的前提。**
2. ✅ **NATS adapter**：`pkg/eventlog/nats`（同步发布等 `PubAck`、`Nats-Msg-Id` 去重、
   分片订阅、显式 ack、`MaxDeliver` 重投上限——消费侧不投 DLQ，见 §4）；`eventlog/kafka`
   未保留——Kafka 路径与对等验证所依赖的旧实现一同删除（见 §5 的对等验证记录）。
3. ✅ **事实信封契约**入代码（含 `event_id` 令牌）；`temporalrouter` 的幂等 token 是
   `event_id`，不再是日志序号。
4. ✅ **run 域接入 log-first**：写入方在**一个 Postgres 事务**里写 `agentos_run_events`
   + run outbox；drainer 注册第二个域。conversation 域是已验证的参照实现。
5. ✅ **投影切日志**：读模型由分片订阅重建（`runprojection.LogProjector`：Poll → 解码信封
   → 幂等落库 → ack；不可解码的记录跳过并 ack）；对等验证 8/8 行一致后，旧的
   "搭 Centrifugo 便车"的 projector 已删除。
6. ✅ **删除 Kafka 代码路径与 profile**：`pkg/kafka`、`internal/repo/stream/kafka`
   （含自研 push 网关）都不存在；`docker-compose.dev.yml` 里没有 Kafka profile。
7. ✅ **跨城**：友城 ingress 桥宿主已接线（§3E 的落点：配置驱动的路由表 + 每域一个分片
   感知的 consumer + `temporalrouter` 循环，零路由不启动）。cell 间用 JetStream **Mirror**
   （只读副本、保留独立，沿用上游流名所以消费侧零改动）或 **Source**（聚合），由
   `scripts/nats/create-cell-links.sh` 按域生成并拒绝两种会毁真相的误用；跨 server 走
   leafnode + JetStream domain（`$JS.<友城>.API`），机制已双 cell 实测（镜像 lag、回填、
   分片过滤 consumer 读通；leafnode 共享普通 subject 的坑也记在 `nats-event-backbone.md` §6）。
   **本轮不做的是"业务细节"**：具体哪些城、哪些 URL、哪些路由内容由业务侧填；`commands`
   流保持"留给无 Nexus 调用方"，生产者属调用方。cell 间普通 subject 的硬隔离（按城分前缀
   或账户）也留作后续。
8. ✅ **WAL 与 warm/cold 层删除**（见 §5）：`internal/repo/pipeline` 整体删除，
   **无补位组件**——不存在"先缓冲后落库"，也不存在 Postgres 当 warm 层。原
   warm/cold 子系统（`internal/state`、`usecase/history`、`MessageRepo` 与
   `messages`/`tool_results`/`archives` 三张表，均为零调用方的死代码）连同
   drop migration 一并删除。正文随「消息完成」事实落库：写入方累计 delta、
   `TEXT_MESSAGE_END` 事实带完整文本（与 `TOOL_CALL_RESULT` 带全量结果对称），
   总线上的 END 副本保持零字节。对话续跑仍走 claim-check blob 快照。
9. ⬜ **记忆平面**：嵌入管线 + pgvector，标记为可重建派生。输入即 §3G 的
   run 时间线事实（含正文）+ S3 分块，无需新 outbox。

---

## 7. 定案的补强

### 7.1 drainer 为什么自研，而不是用现成方案

| 方案 | 为什么不能直接用 | 为什么不借用 |
|---|---|---|
| **Debezium + Connect** | 成熟，但只通往 Kafka 世界（与 §1 的 NATS 决定冲突），且部署形态是 JVM Connect 集群 + 逻辑复制槽——Go 参考实现的 `compose-up` 不该多一个要排障的中间件 | 表形不合：它要求 outbox 行**就是事件本体**（payload 重复写入 outbox 表），我们是 claim-check（outbox 行 = FK，零字节重复） |
| **River**（Go，Postgres 队列） | SKIP LOCKED/退避机制成熟 | 它是**作业队列**，不给 per-entity 顺序——我们的 `ORDER BY (available_at, 实体键, 序号)` + 单投放者正是顺序的来源 |
| **Watermill**（Go，SQL 双端） | — | SQL 端是**偏移表**模型，不是领取模型（无 SKIP LOCKED 竞争领取）；粘上消息层等于把 drainer 换个地方重写 |

自研的代价（不是零）：

- **DELETE 即完成 ⇒ outbox 表是高 churn 热表**，靠 autovacuum 兜住。规模上来先调
  `autovacuum_vacuum_scale_factor`，而不是换实现。
- 每域一个领取循环 = 每域每秒一次轮询；域多时合并成一个循环多源注册。
- "一个部署一个 drainer"是硬约束（§8-2）。

**换回 Debezium 的条件**（触发即换）：① outbox 表 churn 大到 vacuum 追不上；或
② 传播延迟预算 < 100ms 且批轮询已无可压；或 ③ 需要 **CDC**（抓非本应用写入的表变更）——
此时整体回到 Kafka 栈（§7.10 的翻转条件）。
`PendingSource` 接口（ClaimPending/MarkPublished/MarkFailed）就是这个换法的接缝。

### 7.2 故障模式矩阵

| 故障 | 事实路径（里程碑 → 日志） | UI 通道（delta/边界 → Centrifugo） | 结果 |
|---|---|---|---|
| 日志（nats-server）挂 | outbox 行留在 Postgres 等（退避重试） | 不受影响（不经过日志） | 友城/投影延迟；**浏览器照常流式**；事实零丢失 |
| Postgres 挂 | 活动失败（事务未提交） | delta 仍可发（无 Postgres 依赖） | run 停在本活动，Temporal 重试/超时接管 |
| Centrifugo 挂 | 不受影响 | 发布失败 → 写入方 fail-open 记日志 | 浏览器断连；重连靠 history + 读模型追赶 |
| Redis 挂 | 不受影响 | **Centrifugo history/presence 不可用**（engine=redis），已在连接的客户端仍可收推送 | 重连能力下降；工作态（幂等去重）降级 |
| drainer 进程挂 | 租约到期，行重新可见 | — | 另一副本接手；无副本则等重启 |
| 投影 consumer 挂 | 日志按 MaxAge 继续保留 | 不受影响 | 重建 consumer 后从上次 ack 或指定时间继续 |

### 7.3 量级估算（把这个表当预算，不是当口号）

delta 的量级：一场典型 run ≈ 10 消息 × 500 token ≈ 5000 delta ≈ 5–10 MB（JSON）。
**1 万 run/天 ≈ 50–100 GB/天**——但这是 **Centrifugo 投递通道的负载，不是日志的**：
它决定 socket 扇出的带宽与 Centrifugo history 配置，不进日志容量规划。

日志侧：1 万 run/天 × 40 条边界事实 × 2 KB ≈ **800 MB/天 ≈ 24 GB/月**（payload 走 S3 引用）。
JetStream 用 `MaxAge` 保留（天级），一周 ≈ 6 GB 磁盘——量级完全在单机 nats-server 的能力内。

### 7.4 envelope 版本政策

`schema: 1` 起。读者是**宽容读者**：未知字段忽略；`schema` 大于已知版本 → 拒绝并报警
（宁可停，不可猜）。同字段的破坏性改名 = `schema+1` + 新 subject 段（`…/v2` 仅在真要换时）。
没有 Schema Registry 部署件，纪律由契约测试承担。

### 7.5 `commands` 的生产者

生产者只有两类：无 Nexus 契约的调用方（脚本、非 Temporal 系统），以及**本地 UI 队列化控制**
（若未来 BFF 要把控制削峰）。REST 直调控制面的路径不进它。

### 7.6 UI 与日志的关系：没关系（UI 字节不是事实）

**结论**：日志**不**给 UI 供数。UI 时间线由 Centrifugo 承担；日志只承载事实。

- 依据一（职责表）：日志的"绝不能拥有"是 UI 扇出；Centrifugo 的"拥有"是低延迟投递
  AG-UI 时间线。把 UI 字节塞进日志，是让一个为其**不擅长**的负载付存储与一跳延迟。
- 依据二（Centrifugo 自带 consumer）：v6 内置 PG outbox / Kafka / NATS JetStream /
  Redis Stream / PubSub / SQS / Service Bus 七种 consumer，意味着"日志→Centrifugo"的
  适配器**不必我们自己写**——我们那个自研网关与它功能重合。
- 依据三（冲突消解）：若让 Centrifugo 直接消费事实流，消息体就得变成 Centrifugo API 命令
  （`{"method":"publish","payload":…}`），这等于把 UI 传输的语义写进**跨城事实契约**——
  正是本项目要防的"传输语义泄漏进公共契约"。因此两条通道分开。

**放弃掉的收益，明说**：UI 流不可从日志重放。代价由两处兜住——短窗口靠 Centrifugo
history（100 条 / 300s），长窗口靠读模型。跨城镜像得到事实级视图，不含逐字动画。
若哪天要求"浏览器所见必须能逐条重放"，那就是加 `centrifugo_outbox` +
Centrifugo 自带 PG consumer（§7.8），而不是把 delta 塞进日志。

### 7.7 `Handle.BatchMs` 只对 UI 通道有意义

§7.3 里 delta 的条数是 **Centrifugo API 侧的合并**，与日志无关。调大省带宽加延迟，
调小反之；评审只看这一条通道。

### 7.8 什么情况下才需要重新引入"日志→Centrifugo"的适配器

删掉自研网关的前提是：UI 只需 Centrifugo 能直接吃的东西。以下任一成立时需要适配器
（**优先用 Centrifugo 自带 consumer（配置），而不是新写服务**）：

1. UI 通道需要的不是"逐条转发"，而是**跨流的归并**（例如一个浏览器视图同时要 run 边界
   与 plan 事件）——Centrifugo 的 consumer 一次只吃一种 source 形状。
2. 需要对事实做**投影/裁剪**才适合推给浏览器（去掉内部字段、按租户过滤）。
3. UI 通道需要跑**在 Centrifugo 之外的逻辑**（合并、节流、按用户组装）。

优先顺序：自带 consumer（配置）→ drainer 上多输出一条 UI 形状的记录（一次领取、两次发布）
→ 最后才是新写消费者。**任何一步都不许把 UI 传输语义写进跨城事实 subject。**

### 7.9 Centrifugo v6（已升级并验证）+ 一条禁令

**决定**：v6。v5 已停止维护（官方文档明写 "no longer actively maintained"）。

**升级不是改 tag**：v6 重构了整个配置布局。已按新布局重写
`configs/centrifugo/config.json`，并用**真实 v6.9.7 二进制自带的 `checkconfig`** 校验通过：

| v5 | v6 |
|---|---|
| `engine: "redis"` + `redis_address` | `broker: {type: redis, …}`（v6 把 broker 从 engine 拆出）+ `engine: {type: redis, redis: {address: […]}}`（address 是**数组**） |
| `api_key` | `http_api.key` |
| `allow_anonymous_connect_without_token` | `client.allow_anonymous_connect_without_token` |
| `namespaces: […]` | `channel.namespaces: […]` |
| `admin: true` + `admin_password` + `admin_secret` | `admin: {enabled, password, secret}` |

`checkconfig` 有牙的证明：把旧 v5 配置喂给它会明确报错
（`'engine' expected a map or struct, got "string"`、`'admin' expected a map or struct, got "bool"`）。

**兼容性已实测**：配置被 v6.9.7 接受并启动（broker=redis、engine=redis）；我们的 publisher
（HTTP API，`X-API-Key` 与 `Authorization: apikey`）返回 200；我们的 subscriber
（`centrifuge-go v0.10.12`，websocket）完成 publish→subscribe 往返；namespace 的 history 生效。

**禁令（本轮新增）**：**不要把 Centrifugo 的 broker 换成 nats。** v6 的 `broker.type` 支持
`memory|redis|nats|postgres`，但文档对 nats 的定性是 **"at-most-once PUB/SUB only"**——
它不提供 history/presence。换掉等于**静默丢掉重连追赶能力**。要减 Redis，唯一可行方向是
`broker: postgres`（v6 新增）+ presence 用 memory/redis，但那会把实时压力放回 Postgres，
与五角色表冲突，**不作为默认**。

**两个 consumer 的坑**（v6 与 v5 差异）：① `consumers[]` 默认 `enabled: false`，必须显式
`"enabled": true`；② 若走 Kafka consumer，`fetch_max_wait` 默认 500ms（对逐 token 太慢，
需调到 10–20ms）——走 NATS/PG consumer 无此问题。

**已收尾（原为已知偏差）**：① 两个客户端库已升到最新——`centrifuge v0.39.3`、
`centrifuge-go v0.12.1`（原 v0.35.0 / v0.10.12），升级后无需改代码；② conformance 套件现在
可以指向**真实部署的 v6 容器**：
`CENTRIFUGO_TEST_URL=http://127.0.0.1:8000 CENTRIFUGO_TEST_API_KEY=<configs/centrifugo/config.json 里的 key> go test ./internal/repo/stream/centrifugo/`。

②的过程暴露了套件自身的一个错误假设，值得记下来：它的契约写着"每个场景从干净 channel 开始"，
但这只在"每次 New() 都新建一个总线"时成立；真实 broker 的 history 在服务器里，会跨场景、跨
运行泄漏。**而这个泄漏会伪装成通过**——`publish-then-replay` 在脏 channel 上"通过"，是因为它
重放的是上一轮跑过的同一份 timeline。修法是让每个场景、每一轮都用自己的 channel（套件内部派生
`<Handle.Channel>-<run token>-<场景名>`），这也是"套件能跑共享服务器"的前提。

### 7.10 为什么是 NATS JetStream（含实测）与翻转条件

被认真比较过的三家：Kafka/Redpanda、NATS JetStream、Redis Streams。

**Redis Streams 先出局**（实测，本地 `redis:7-alpine`，精确 `MAXLEN 5` 写 10 条，
之后才建消费组并指定"从头读"）：只读到 `v6…v10`，`v1…v5` 永久不可得且**无任何报错**；
对被裁条目 `XCLAIM` 返回空。**Redis Streams 没有按时间的保留**——窗口由条目/容量驱动、
生产者侧、对落后消费者静默截断。本项目已因此拆掉过一个 `MAXLEN ~ 1000` 的 WAL。

**Kafka 与 JetStream 的实测对照**：

| 维度 | Kafka / Redpanda | NATS JetStream | 证据 |
|---|---|---|---|
| 空闲内存 | **522.4 MiB** | **8.5 MiB** | `docker stats` 实测 |
| 镜像体积 | 687 MB | 42.1 MB | `docker images` 实测 |
| 发布端按业务 ID 去重 | ❌ 同 key 同 payload 两个独立生产者 → `high_watermark 2` | ✅ 同 `Nats-Msg-Id` 发两次 → 只存 1 条 | 两端实测 |
| 按 key 并行 + 键内有序 | ✅ 免费（k1→partition 5、k2→partition 3） | ⚠️ 要自己分片：`--filter='ord.a.>'` 的 consumer 按流序拿到 `a1,a2…` | 两端实测 |
| 按时间保留、与消费者进度无关 | `retention.ms` | `MaxAge` | 文档 |
| 跨 cell 复制 | MirrorMaker 2（Connect 集群，另一个系统） | **Mirror/Source 是一等公民**（ADR-59）：只读精确副本、序号/时间戳保留、**保留策略独立**、自带 lag/last-seen | 文档 |
| 下游生态 | 富（Connect/Debezium/Schema Registry/Flink/Iceberg sink） | 薄 | — |
| Go 契合 | franz-go（好） | `nats.go`（原生） | — |
| 团队既有经验 | — | template 时代运行过 nats-server（当时是 **core NATS 的请求/应答 RPC**，运维面重合、JetStream 语义仍是新的） | `archive/go-clean-template` |

**判定**：本项目选 **NATS JetStream**，因为 ① 在已定 roster 下 Kafka 的生态收益**为零**
（Connect/Debezium/Schema Registry/Flink 全判出局），我们本来就要写自己的 consumers；
② 运维重量差一个数量级；③ 跨 cell（residency）复制是一等公民且保留独立；
④ 发布端幂等可按我们自己的 `event_id` 做 broker 级去重；⑤ Go 原生。

**代价（明确接受）**：分片约定归我们（分片号进 subject，一次定死；但 consumer 数可与分片数
解耦）；下游 sink 自己写；与 Kafka 世界互通要靠桥。

**翻转条件（硬条件，任一成立就整套回到 Kafka，并补齐 Debezium/Schema Registry/Connect，
不许半用）**：
1. 需要 **CDC** 语义（抓非本应用写入的表变更）；
2. 需要与**已在 Kafka 世界的友城/数仓直接互通**。

两条都是"生态/互操作"，不是技术能力——**语义需求决定要不要日志，运维偏好与生态只在满足
语义之后决定选哪家**。

---

## 8. 已定案，不再讨论

| # | 定案 |
|---|---|
| 1 | log-first：唯一持久写入目标是 Postgres（或外部传输的 outbox 行，见 §7.10 翻转条件）；日志是派生投递；无任何双写层 |
| 2 | 日志 = **NATS JetStream**，只当事实高速公路：不是 command bus、不是 WAL、不承载 UI 字节、不是真相 |
| 3 | delta 不进任何 Postgres、不进日志：只走 Centrifugo API 通道 |
| 4 | UI 时间线由 Centrifugo 投递；自研 push 网关删除 |
| 5 | WAL 删除且无补位 |
| 6 | 幂等令牌 = `envelope.event_id`，同时作为 `Nats-Msg-Id`；投递是 at-least-once，消费者必须按 `(entity, seq)` 幂等，**不得表述为 exactly-once** |
| 7 | 按实体域分 stream；subject = `<prefix>.<domain>.<shard>.<entity_id>`；**分片号进 subject**（JetStream 的 worker pool 不保序） |
| 8 | 操作跨城走 Nexus；事实跨城走日志（Mirror/Source）；`commands` 仅兜底 |
| 9 | Redis 只做工作态 + Centrifugo 的 engine；**Centrifugo 的 broker 禁止换成 nats**（at-most-once、无 history） |
| 10 | OPA/MCP网关/Registry/Eval/Vault 等是部署平面，port 保留、实现不进 core |
| 11 | `agentos/core\|control\|process` 零 Temporal import（测试锁定）；传输实现细节同样不进公共契约 |
| 12 | 先落 `pkg/eventlog` 传输中立 port，再落 NATS adapter；Kafka 代码路径在对等验证通过后删除 |
| 13 | 翻转回 Kafka 仅当**需要 CDC** 或**需要与 Kafka 世界互通**；此时整套补齐生态，不许半用 |
| 14 | Centrifugo v6（v5 已停止维护），配置按 v6 布局并用 `checkconfig` 校验 |
