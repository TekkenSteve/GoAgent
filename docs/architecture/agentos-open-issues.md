# AgentOS 未决问题与解决方案（提案，非定案）

> 定位：本文是**提案**。逐条记录「核验时发现的问题 → 根因 → 备选方案与取舍 → 推荐 → 验收方式」。
> 定案后并入 [`agentos-panorama.md`](agentos-panorama.md)，本文随之收敛。
> 原则不变：不为 MVP 妥协、不留兜底、不为不存在的需求造构件。
> 凡标「待实测」的结论，实施前必须先测——本文不把没测过的 NATS 语义写成事实。

## 0. 清单与优先级

| # | 问题 | 影响 | 推荐方案 | 阻塞级别 |
|---|---|---|---|---|
| 1 | cell 间普通 subject 无硬隔离 | 本城写作出城（residency 风险）；Source 可能重复 | 短期纪律 + 中期 per-cell 前缀 + subject transform（**已实测**） | P0（合规相关） |
| 2 | 消费侧 poison 事实没有终局 | 事实静静卡在 consumer，无 DLQ 无告警 | adapter 内 poison 策略（仅 router 启用）+ advisory 告警 | P0 |
| 3 | 路由后加只能前向 | 新路由看不到已 ack 的历史事实 | `consumer reset --sequence` 回填 runbook（**已实测**） | P1 |
| 4 | ingress 启动要求流已存在 | 镜像 cell 首启时 crash-loop | 启动时有界重试等流出现 | P1 |
| 5 | `commands` 域无生产者 | 域与流空转 | 等第一个真实调用方（先做入队端口 + outbox） | P2 |
| 6 | `plan.events` 域声明却无人发布 | 终态形状与实际能力不一致；plan 事实无跨城通道 | 接上 plan outbox（或收回声明） | P2 |
| 7 | 跨城操作只能寻址一个 Nexus endpoint | 一部署无法同时调两个友城 | 部署级 peer→endpoint 映射 + 节点目标城 | P1 |
| 8 | DSH 路径事实失败 fail-open | **静默丢里程碑**（无重试归属） | 默认 fail-hard（一致性优先），有限重试作增强 | P0 |
| 9 | 超大 payload 的 claim-check 未实现 | 超限即发布失败 → 发布 DLQ，不是文档说的引用 | 生产者侧 claim-check（S3 引用 + resolver） | P2 |
| 10 | pgvector 记忆平面未施工 | 记忆/检索这条产品线为零 | 独立 consumer + 可重建索引（见 §10） | P2（独立一轮） |
| 11 | native 团队里的 agent 定义不生效 | 团队声明了 model/system_prompt/tools，子运行只拿到 agent_id；解释器从不解析它 | `team.Expand` 保留定义并在解释器起子运行时应用（模型/提示/工具） | P1（native 能力） |

---

## 1. cell 间普通 subject 没有硬隔离

> **状态（已实施脚本旋钮）**：`create-cell-links.sh` 现在有 `AGENTFW_NATS_UPSTREAM_SUBJECT_PREFIX`
> 与自动推导的 `subject_transform`（同前缀不加 transform）。跨前缀拓扑已双 cell 实测：本城流名用
> 本城前缀、`mirror.name` 用上游前缀、subject 被重写，生产的 reader 零改动读到。硬隔离本身仍是
> 部署拓扑选择（分前缀 / 账户 / 不做），本条不替部署方做决定。

**现象（已实测）**：两个 cell 用 leafnode 互联后，B 城往 `agentos.plan.events.*` 直发，消息也落进 A 城同名流。所以"本城写入不出城"今天靠的是**部署纪律**（一个域一个写入城），不是机制。

**根因**：leafnode 的语义就是"把 hub 的 subject 空间扩展到 leaf"；JetStream domain 只解决 **API 寻址**（`$JS.<domain>.API`），不隔离普通 subject。

**备选**

- **A. 按城分 subject 前缀**（每城 `AGENTFW_NATS_SUBJECT_PREFIX=agentos-towna`）：subject 不重叠 ⇒ 天然不污染。**已实测**：给来源加 `subject_transform` 把 `<上游前缀>.>` 重写成 `<本城前缀>.>`，**mirror 与 source 都接受**该字段，且我们**生产的 reader 零改动**就能读到——B 城（本地前缀 `agentos-b`）的镜像流以本城前缀命名、上游流用上游前缀命名、带 transform，生产 reader 以 shard 过滤读到 A 城事实。
  **由此暴露一个脚本缺陷（必须修）**：分前缀时，**本城镜像流名要用本城前缀派生**（`AGENTOS-B_RUN_TIMELINE`），而 `mirror.name` 要用**上游**流名（`AGENTOS_RUN_TIMELINE`）；`create-cell-links.sh` 现在用本地前缀去算上游流名，跨前缀拓扑下会指向一个不存在的上游流。修法：加 `AGENTFW_NATS_UPSTREAM_SUBJECT_PREFIX`（默认=本地前缀，兼容同前缀拓扑）与可选的 `AGENTFW_NATS_SUBJECT_TRANSFORM`（默认由两个前缀推导）。
- **B. NATS 账户隔离**：两城不同 account，leafnode 只导出 `$JS.<domain>.API` 服务与必要 subject。收益是硬隔离且 subject 名不变（消费侧零改动）；代价是账户/导出/JS 跨账户 API 的配置复杂度显著上升，配错的表现是"复制静默不工作"。
- **C. 不做硬隔离**：保留 §6 的纪律 + 补可观测（consumer lag、各流直发计数）。

**推荐**：短期 C（现状，已文档化）→ 中期 A（已实测可行，只多配置：先补脚本的 upstream 前缀/transform 两个旋钮）→ 若出现 residency 硬合规要求再上 B。**验收**：双 cell 实测——B 城直发不再出现在 A 城流；A 城事实经 transform 后以本城 subject 出现在 B 城，且 ingress 无改动就能读到（reader 侧已验）。

## 2. 消费侧 poison 事实没有终局

> **状态（已实施）**：`pkg/eventlog/nats` 新增 `ReaderConfig.OnPoison`（`PoisonRetry` 默认 /
> `PoisonDeadLetter`），park 时投 `agentos.dlq.<域>` 并 ack、带 `AgentOS-Poison-*` 头；port 不加字段。
> ingress 桥启用 Park，投影保持默认 Retry（注释里写明理由）。真实 NATS 实测：第一条交付给消费者、
> 最后一条用于 park，DLQ 里有记录且原 consumer 不再收到。`MaxDeliver` 的最后一跳用于 park，
> 所以消费者实际尝试 `MaxDeliver-1` 次。

**现象**：router / projector 的失败语义都是"不 ack → 重投"；`MaxDeliver=8` 耗尽后 JetStream **停止投递**，事实静静卡住——没有 DLQ、没有告警（`pkg/eventlog/nats/reader.go` 设了 `MaxDeliver`，没有任何消费者读投递次数）。上一轮我从 port 里删掉 `ConsumedRecord.DeliveryAttempt` 是对的（消费侧 DLQ 曾是空承诺），但**运营终局仍然缺**。

**根因**：port 不该承诺 DLQ（消费者失败多为瞬时，按"读不了"投 DLQ 会让投影永久少一行）；而 **adapter 知道投递次数与 JetStream 语义**，poison 处理属于传输层策略。

**备选**

- **A. poison 策略放回 adapter，按 consumer 选择**：`ReaderConfig.OnPoison: Park|Retry`（默认 Retry）。Park 时对 `NumDelivered >= MaxDeliver` 的记录：先重投到 `agentos.dlq.<domain>`（保留原信封与头），再 ack，并记 Error 日志与指标。**port 不加字段**（adapter 内部读 `metadata.NumDelivered`）。
- **B. 只告警**：订阅 `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>`，转指标/告警，人工从日志重放。
- **C. 现状**。

**推荐**：A **只给 ingress router 启用**，**projector 永远 Retry**——这条是硬规则：Postgres 抖动是瞬时的，把事实 park 掉等于丢真相；而 router 的失败在 Temporal 侧，park 后事实仍在日志与 DLQ 里，不丢。B 作为统一可观测性并行补上。**验收**：adapter 单测（投递次数到 MaxDeliver → 进 DLQ 且 ack；Retry 策略不投）+ 集成（构造永远失败的 route，断言进 DLQ 且 consumer 不再卡）。**待实测**：`CreateOrUpdateConsumer` 对已存在 consumer 改 `MaxDeliver` 是否被接受（不可改的字段会报错）。

## 3. 路由后加只能前向

> **状态（已实施）**：runbook 写进 `nats-event-backbone.md` §6（查 First Sequence →
> `nats consumer reset <流> <consumer> --sequence=N -f`），`consumer reset` 的重放已实测。

**现象**：ingress consumer 把"未匹配"的事实 ack 掉（设计如此，见 §3E：空路由表的 consumer 会吞掉历史），因此**新加一条路由只能看到之后的事实**。

**根因**：消费进度是 consumer 的属性；未匹配即 ack 是为了不让无主事实永远重投。

**备选**

- **A. 用 NATS 自己的 reset 原语回填**（**已实测**）：`nats consumer reset <stream> <consumer> --sequence=<第一个保留序号> -f` 让**同名 consumer** 从头重放（实测：reset 后 `Unprocessed Messages: 1`，生产 reader 再次读到同一条事实，ack 后归零）。因为投递按 `(entity, seq)` 幂等、router 的 token 是 `event_id`，重放安全。runbook = 改路由表 → reset 到想要的序号 → 消费者自己追平；**不需要删 consumer、不需要新配置、不受 DeliverPolicy 不可改的约束**。
- **B. 删 consumer 重建**：新建时按 `DeliverPolicy: DeliverAll` 或 `ByStartTime` 从更早处开始（回填已实测）。适合"要换 DeliverPolicy 本身"的场景，否则 A 更省。
- **C. consumer 名带路由表指纹**：改路由 = 新 consumer = 自动回填。代价：旧 consumer 变孤儿、每次编辑都全量重放（可能很大）。
- **D. 未匹配不 ack**：等 MaxDeliver 后进 DLQ——把"以后可能有用"的事实堆进 DLQ，不推荐。

**推荐**：A（runbook 一条命令，已验证）；B 作为"要改 DeliverPolicy"时的备选；C 记作"路由编辑成为常态操作后再考虑"。**验收**：把这条 runbook 写进 nats-event-backbone（含"第一个保留序号怎么查"），并演练一次"reset → 新路由收到旧事实"。

## 4. ingress 启动依赖 consumer 所在流已存在

> **状态（已实施）**：adapter 暴露 `ErrStreamNotFound`（与其它失败可区分），宿主
> `retryUntilStreamExists` 只对这种错误做有界等待（60s/1s），其余立刻失败。单测覆盖三条路径
> （等待后成功、非该错误立即失败、父 ctx 取消）。

**现象**：`NewReader` → `CreateOrUpdateConsumer` 在流不存在时报错 → `l.Fatal`，app 起不来。镜像 cell 若在 mirror 建好之前启动，就 crash-loop（compose 里已用 `nats-create-streams` 的 `service_completed_successfully` 兜住本城流，但跨城 mirror 是运维动作）。

**备选**：**A. 启动时有界重试**（如 60s 指数退避等流出现，超时才 fatal）；**B. 保持 fatal** + 文档要求运维顺序。

**推荐**：A。把"顺序事故"变成"启动慢"，但要**只对"流不存在"重试**，其余错误（配置错、权限）立刻 fatal，避免把真问题吞成 60 秒等待。**验收**：单测（reader 工厂第 N 次成功；配置错立即失败）+ compose 里验证"先 app 后 stream"不再致命。

## 5. `commands` 域没有生产者

**现状**：域已声明、`AGENTOS_COMMANDS` 流已 provision，但无 outbox、无入队 API。文档已写明"生产者属调用方"。

**设计（若要做）**：复用 run outbox 的整套模式——`commands_outbox` 表 + `PendingSource` + drainer 注册第三个域 + 一个 `EnqueueCommand` 服务端口（REST/gRPC 暴露给无 Nexus 的调用方）；消费侧由 ingress 路由表把 `commands` 域映射到控制 workflow（SignalWithStart）。这样"命令"与"事实"共用同一条耐久投递与同一套 `event_id` 幂等。

**推荐**：**等第一个真实调用方**。没有生产者时建表 + API 是空转，而域与流已预留，成本不随时间涨。若要做，先做"入队端口 + outbox"，不要发明新的消费语义。

## 6. `plan.events` 域声明了却没有人发布

**现象**：`DomainPlanEvents` 在 port 里、`AGENTOS_PLAN_EVENTS` 流已 provision，但**全仓没有任何发布者**；plan 事件的耐久副本在 Postgres（`plan_events` + `AppendPlanEvent` 带序号），实时尾巴走 Centrifugo（`planstream`，LiveOnly，PG 兜底重放）。

**根因**：plan 域走的是"PG 真相 + UI 通道"，没接 log-first；而 §4 的终态形状里它是一条正式的流。

**备选**

- **A. 接上**：加 plan outbox（与 run 同形：`plan_events` + `plan_event_outbox` 同事务写 + drainer 注册第三个域），投影可选。收益 = plan 事实有跨城通道、plan 读模型可从日志重建；代价 = 迁移 + sqlc + drainer 接线 + 测试（中等）。
- **B. 收回声明**：像 `messages` 那样从 port 与流表里删掉 `plan.events`，明确"plan 事实不出城；跨城想看 plan 用 Nexus 操作（F）"。代价 = 改定案文档 + 删流。

**推荐**：A，但排在后面（流是空的，不阻塞任何东西）。理由：panorama 已声明它，"删声明"是改定案，而 A 让"投影 / 友城 / 审计"对 plan 域也成立。若业务侧明确不需要跨城 plan 可见性，B 更省 —— 这是个业务判断，不是技术判断。

## 7. 跨城操作只能寻址一个 Nexus endpoint

> **状态（已实施）**：`AGENTFW_NEXUS_PEERS_JSON`（友城 → endpoint）经 `RuntimeConfig`/`WorkerConfig`
> 进入 plan runtime，随 workflow input 传给计划工作流；`PlanNodeSpec` 新增 `peer` 字段；启动时
> `validatePlanNodePeers` 拒绝未映射的 peer（计划快速失败），计划扩展出来的节点在派发时同样
> 拒绝（不会静默退回本地 endpoint）。**顺带修掉一个潜在缺陷**：app 从未把
> `AGENTFW_TEMPORAL_NEXUS_ENDPOINT` 传给 plan 调用方，非默认 endpoint 的部署会让所有节点调错
> endpoint——现在一致。单测锁定解析（`NexusPeers()` 的四类输入）、寻址（本地/友城/未映射）、
> 启动校验与配置贯通；swagger 已随 `peer` 字段重新生成，README 三份同步该字段。

**现象**：`planWorkflowInput.NexusEndpoint` 来自部署配置（默认 `agentos`），所有节点的 Nexus 操作都用它（`plan_workflow.go:1040` 的 `workflow.NewNexusClient(runtime.NexusEndpoint, …)`）。一个部署无法同时寻址 A 城与 B 城的 endpoint。

**备选**

- **A. 部署级 peer→endpoint 映射**：`AGENTFW_NEXUS_PEERS_JSON={"townb":"agentos-townb"}`，让 plan 节点/plan spec 能声明目标城，workflow 里按目标选 endpoint。要点：endpoint 名必须**随 workflow 确定性传入**（现在已经在 input 里，扩展成 map 或 per-node 字段即可，不需要非确定 API）。
- **B. 单一 endpoint + Nexus 侧路由**：代码零改动，但要额外部署一个转发服务，且 Nexus endpoint 本身不做路由。
- **C. 一城一部署配置**：不可行（同一进程要调多个友城）。

**推荐**：A。`AGENTFW_NEXUS_PEERS_JSON` 属部署配置（业务填"有哪些友城"），节点只声明"目标城"这个业务语义。**验收**：单测锁定 endpoint 选择；双 namespace/cell 实测（A 城 plan 节点调 B 城 endpoint 并拿到承诺）。

## 8. DSH 路径的事实失败是 fail-open（会静默丢里程碑）

> **状态（已实施）**：`writeEvent`/`finishRun`/`publishTerminal` 全部改为 fail-hard——事实落不了库就
> 失败该 run（RUN_STARTED 落不了则根本不启动），flush 失败也把终态改成 failed。另外发现并修掉
> 同一失败类的第二处：SDK 通知因监听缓冲满被丢弃时（原先只记 warning），现在标记该 session 并让
> consume 循环失败该 run（丢一个 delta 会让完成消息的正文不完整）。单测覆盖这三条。

**现象**：`internal/repo/agentos/dshbackend/backend.go:179-190` 里，事实写失败只记一条 `fail-open` 日志然后继续消费事件。DSH 的事件来自 SDK 子进程的 out-of-band 流，**没有 Temporal activity 可以重试** ⇒ 里程碑可能丢；而其它路径的承诺是"写失败即失败、由 Temporal 重试"。

**备选**

- **A. 消费循环内有界重试 + 背压**：按退避重试（复用 recorder 的单次重试策略），仍失败则**停止消费/断开子进程**，让上层重试整段，而不是丢。
- **B. 本地 spool（先写磁盘再投）**：等于把 WAL 请回来，**与 §5 的裁定冲突**，明确不做。
- **C. 默认 fail-hard**：写失败即终止该 DSH run，语义与其它 backend 一致；代价是一次 Postgres 抖动会中断一次 run（但事实不丢，可重跑）。

**推荐**：C 为默认（"事实没落库就不宣布成功"，一致性优先），A 作为增强（有限重试后再 fail-hard）。**明确禁止 B**，理由写清：WAL 已被裁定删除且无补位。**验收**：单测（recorder 失败 → run 终止而不是继续消费）；不需要新表。

## 9. 超大 payload 的 claim-check 未实现

**现象**：信封注释承诺"过大的记录放存储引用"（`pkg/eventlog/envelope.go`、§3G、§4），但**没有任何尺寸判断、上传或解析代码**（生产路径与消费路径都没有）。今天的真实行为：超过 JetStream 单条上限（默认 1MB）→ 发布失败 → drainer 退避重试到耗尽 → 进**发布** DLQ。不丢，但不是文档说的"引用"。

**设计（A，推荐）**：**生产者侧 claim-check**

1. 阈值有**唯一来源**：与 broker 的 `max_payload` 对齐（`AGENTFW_NATS_MAX_PAYLOAD`），不散落在各处。
2. 超限时：先写 S3（artifact 平面已有），再把 `{"ref": "s3://…"}` 放进 payload，并在信封上标记（`payload_ref: true` 或 `payload.kind`）。
3. 消费侧：注入可选 `BlobResolver`；只有需要正文的消费者（投影的正文列、记忆平面、友城索引）解析引用，**不需要正文的消费者不因 resolver 缺失而失败**。
4. 顺序：S3 先写成功、再写"带 ref 的事实行"，所以不会出现"行里有 ref 但对象不存在"。

**备选**：B. 调大 `max_payload`（把问题推给内存）；C. 不实现，把限制写清（但 `TOOL_CALL_RESULT` 本来就可能很大，这正是要解决的）。

**验收**：单测（>阈值 → ref、<阈值 → 内联、无 resolver 时的降级行为）+ 集成（跑一次大结果，DB 行里是 ref，投影能解析回正文）。

## 10. pgvector 记忆平面（§6.9）

**现状**：无迁移、无依赖、无管线；`pgvector` 只出现在文档里。

**设计（按 §3G 的定案展开）**

- **输入只有一个**：事实日志（`TEXT_MESSAGE_END` 带累计正文、`TOOL_CALL_RESULT` 带全量结果）+ S3 分块。**禁止第二事实源**（原消息表已删除，不要以"索引需要"为名复活它）。
- **独立 consumer**：不要挂在投影 consumer 上（嵌入是慢外呼，会拖慢读模型）。按域/分片读事实，与投影同样的"落库后 ack"。
- **表与幂等**：`agentos_memory_chunks`（`vector` 列 + run_id/thread_id/tenant/时间/`source_event_id`/`chunk_index`），`(source_event_id, chunk_index)` 唯一 ⇒ 重复消费是 upsert。
- **可重建是硬约束**：删表 → 重建 consumer（`DeliverPolicy: ByStartTime`）→ 重放。不支持重建的索引"不是索引，是新真相"。
- **端口**：`Embedder`（provider 实现属部署平面）与 `MemoryRetriever`（相似度 + 租户/时间过滤）；core 不含任何模型客户端。
- **部署面决定（先定再做）**：需要 `CREATE EXTENSION vector` ⇒ compose 的 Postgres 镜像要换成带 pgvector 的镜像（如 `pgvector/pgvector:pg18`），并确认托管 PG 的扩展可用性。
- **验收**：单测（分块 / 幂等 / 重建路径）；集成（跑一次 run → 检索召回该 run 的消息）。

**优先级**：独立价值、不阻塞跨城；建议跨城收口后单独开一轮。

---

## 11. native 团队里的 agent 定义不生效

> **状态（已收录，未施工）**：本轮把 native 的 step/team 执行挂到控制面时发现，非新增。

**现象**：`TeamSpec.Agents` 声明 `model_ref`/`system_prompt`/`tools`，`team.Expand` 会注册并校验
这些定义，然后把 `agent_ref` 只解析成 `Step.AgentID` 就丢掉定义；解释器执行 agent 步骤时只从
`step.Input["message"]`/`["system_prompt"]` 取值，从不看 `Step.AgentID`、模型或工具。所以
"团队组合"目前只贡献了一个 id：子运行使用解释器传入的提示与默认模型，工具也不会来自定义。

**影响**：声明式团队（README 的 Multi-Agent Teams）与它的名字不符——同一个 team spec 在
不同部署下行为一致但都不按定义执行；使用方会以为换了 `model_ref` 就换了模型。

**备选**：
(a) **定义随步骤走**：`team.Expand` 把解析后的定义（model/system_prompt/tools）写进生成步骤的
    `Input`，解释器起子运行时读取它并填 `AgentWorkflowInput`（模型、工具、提示）。改动局限在
    expand + 一个步骤执行函数，且不改变端口形状。
(b) **子运行读定义**：子运行按 `AgentID` 从 `AgentRepo` 读定义（需要 agent 存储进 native 路径，
    并处理"定义不存在"）。引入运行时依赖与缓存问题，比 (a) 重。
(c) 删掉 TeamSpec 里的 agents 字段，只保留 steps（否认该能力）。

**推荐**：(a)。定义是团队作者写下的东西，展开时就该固化成步骤的一部分；这样解释器不需要查阅
任何外部存储，执行仍完全由 workflow 输入决定（可重放）。

**验收**：一个声明了 `model_ref` 与工具白名单的团队，子运行的 `AgentWorkflowInput` 带上该模型与
工具；把 `model_ref` 改掉，子运行随之改变；定义缺失时展开失败并指出是哪一步。

---

## 12. 实施顺序与进度

1. **P0（正确性/合规）**：✅ §8 DSH fail-hard（含通知丢弃）→ ✅ §2 poison 终局（router Park；advisory 告警未做，park 已有 DLQ + 日志）。
2. **P1（能力完整）**：✅ §4 启动等待流 → ✅ §3 reset runbook → ✅ §7 Nexus peer 映射（含修掉 app 未把 endpoint 传给 plan 调用方的潜在缺陷）。
3. **P2（等真实需求）**：🔶 §1 脚本旋钮已实施并实测（硬隔离仍待部署决策）、⬜ §6 plan outbox 或收回声明、⬜ §5 commands 生产者、⬜ §9 claim-check、⬜ §10 记忆平面。

每条的"待实测"项在动手前先测，测完把结论写进对应章节（本文不保留没测过的 NATS 语义）。

**本轮已测掉的语义**（双 cell，nats 2.15 + `$JS.<domain>.API` + leafnode）：

| 语义 | 结论 |
|---|---|
| mirror + `subject_transform` | 接受，且 subject 真被重写（`agentos-a.…` → `agentos-b.…`） |
| source + 每条来源的 `subject_transform` | 接受，同样重写 |
| 分前缀拓扑下生产 reader 可读 | 可读（镜像流名用本城前缀、`mirror.name` 用上游流名） |
| `consumer reset --sequence=N` | 生效：同名 consumer 从头重放，ack 后归零 |
| `CreateOrUpdateConsumer` 的 MaxDeliver/FilterSubjects | 可随配置更新（reader 的 ensureConsumer 即走这条） |
