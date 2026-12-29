# 事件骨干：NATS JetStream 操作规范

> 定位：**从属文档**。角色、边界与一切裁定见 [`agentos-panorama.md`](agentos-panorama.md)；
> 本文只写操作细节——stream/subject 命名、分片、保留、消费约定、复制、创建脚本。
> 一句话边界：**JetStream 是高速公路（事实），不是真相源、不是 command bus、不推浏览器。**

---

## 1. 命名规范

```
subject = <prefix>.<domain>.<shard>.<entity_id>
例：      agentos.run.timeline.7.4f2c1e8a-…-run-id
stream  = 大写域名的单段形式（NATS 流名不允许点号）
```

| Stream | subject 前缀 | 保留（MaxAge） | 消费者 |
|---|---|---|---|
| `AGENTOS_RUN_TIMELINE` | `agentos.run.timeline.>` | 天级 | 投影、友城、分析 |
| `AGENTOS_PLAN_EVENTS` | `agentos.plan.events.>` | 天级 | 投影、运维 |
| `AGENTOS_CONVERSATION_EVENTS` | `agentos.conversation.events.>` | 天级 | 跨城镜像、分析 |
| `AGENTOS_COMMANDS` | `agentos.commands.>` | 短 | 无 Nexus 路径的调用方进入 |
| `AGENTOS_DLQ` | `agentos.dlq.>` | 月级 | 运维、重放工具 |

**逐 token 的 delta 不进任何 stream。** 它是 UI 字节，走 Centrifugo（panorama §3C）。

## 2. 分片：为什么必须自己分

JetStream 的并行单位是"**一个 consumer + N 个 worker**"，而 worker 之间**不保序**——官方
文档明说 worker pool 分摊负载、共享同一个 position（`Scaling a consumer` 与
`Ordered consumers` 是两页，正是这个取舍）。所以"键内有序 + 并行"必须由我们把分片写进
subject：

```
shard = hash(entity_id) % SHARDS        # SHARDS 默认 16
```

- 消费者按 `agentos.<domain>.<shard>.>` 过滤；**一个 consumer 可接管多个分片**。
- 因此 **SHARDS（16）与消费者数解耦**：4 个消费者各管 4 片 → 日后 8 个各管 2 片，
  **不需要重映射、不需要停机迁移**。（Kafka 也能做到等价效果，但分片语义由 broker 隐式
  承担；NATS 里它是我们显式拥有的约定。）
- **一次定死**：改动 `SHARDS` 会改变既有实体的分片归属，跨变更期的顺序不再保证。
  16 是留了余量的起点。

## 3. 保留与 DLQ

- 保留用 **`MaxAge`**（按时间），不是按条数。**不要用 `MaxMsgs`/`MaxMsgsPerSubject` 当保留
  手段**——那是容量驱动的**静默截断**，与我们在 Redis Streams 上实测到并否决的失效模式同类。
- 每个 stream 的保留策略**独立**于消费者进度：一个今天才建的 consumer、或离线数天的友城，
  只要在 `MaxAge` 内就能从头追上。
- DLQ 在**发布路径**：drainer 的发布失败预算耗尽后把毒丸**重投**到 `agentos.dlq.<domain>`
  （由 drainer 完成，不改 broker 配置；退避见 `§7.1`）。
- 消费侧的 poison 处理是**由消费者按策略选**的（`ReaderConfig.OnPoison`，见 §5），不是 port 的
  承诺：port 只保证 at-least-once，"消费不动怎么办"是传输层投递预算的属性。默认
  `PoisonRetry`（一直重投，投影用这个——把"落库暂时不可用"的事实 park 掉等于让投影永久少
  一行，这是事实路径唯一不能犯的错）；`PoisonDeadLetter` 把耗尽投递预算的记录**投到
  `agentos.dlq.<域>` 再 ack**，只给 ingress 桥用（它的失败属于 Temporal 或记录本身，而记录
  在日志与 DLQ 里都还在，park 不丢东西）。**MaxDeliver 的最后一跳用于 park**，所以消费者实际
  尝试 `MaxDeliver-1` 次。

## 4. 发布约定

```go
// 伪码：事实的发布
ack, err := js.PublishMsg(ctx, &nats.Msg{
    Subject: "<prefix>.<domain>.<shard>.<entity_id>",
    Header:  nats.Header{"Nats-Msg-Id": []string{envelope.EventID}},
    Data:    encodedEnvelope,
})
// 等到 ack（PubAck）才认为发布成功；drainer 必须在 ack 之后才 DELETE outbox 行
```

- **同步发布等 `PubAck`**：这是 drainer"发布成功才删行"的依据。
- **`Nats-Msg-Id = envelope.event_id`**：broker 在 stream 的 **duplicate window** 内拒绝重复
  存储（默认 2m，随 stream 配置）。**这是 NATS 相对 Kafka 的实质优势**：Kafka 的幂等生产者
  只在同一 producer session 内去重，跨进程重启的重复投递要靠消费者兜。
- **去重的边界要说准**：窗口是**时间窗**。drainer 宕机一小时后重投已发布过的行，窗口外仍会
  重复 → **消费者必须按 `(entity, seq)` 幂等**。整套投递是 **at-least-once**，不得表述为
  exactly-once。

## 5. 消费约定

| 项 | 值 |
|---|---|
| consumer 类型 | durable + pull + `AckPolicy: explicit` |
| `AckWait` | 按处理时长的上界设置（如 30s） |
| `MaxDeliver` | 有界（如 8）：**最后一跳用于按 `OnPoison` 处置**——`PoisonRetry`（默认，投影）继续重投，`PoisonDeadLetter`（ingress）投到 `agentos.dlq.<域>` 并 ack。所以消费者实际尝试 `MaxDeliver-1` 次 |
| ack 时机 | **业务落地之后**（Postgres 写/读模型写完成才 ack），绝不 ack-then-process |
| 重放 | 重建 consumer，用 `DeliverPolicy: ByStartTime`（等价于 Kafka 的 reset offsets），或按需 `ByStartSequence` |
| 并发 | 每个分片一个 consumer + 一个 goroutine；一个 consumer 可管多个分片 |

**消费者必须幂等**：`(entity_id, 事件序)` 唯一约束/upsert。日志保证"不丢"，不保证"不重"。

## 6. 跨 cell / 跨城复制（已实测）

JetStream 提供两种一等公民机制（ADR-59）：

| | Mirror | Source |
|---|---|---|
| 上游数量 | 恰好一个 | 一个或多个 |
| 序号 | **保留上游序号**、时间戳与 subject 一致 | 重新编号、跨上游无顺序保证 |
| 能否直发 | **否——只读**，不监听自己的 subject | 可以（可同时接收直发） |
| 保留策略 | **独立**（上游 7 天、镜像可永久） | 独立 |
| 事后改配置 | 不行（删除重建，上游数据仍在，会自动追平） | 可以（增删上游/过滤） |

**一个域只有一个写入城**，这条规则决定选哪种：本城不写的域用 Mirror（只读副本）；本城也
写的域用 Source（聚合），此时两边的消费者都会看到双向的事实。

**跨 server 的硬前提**：两个 cell 是各自完整的部署，复制需要通路——用 **leafnode** 把 B 城
连到 A 城（`leafnodes { remotes: [{ url: "nats-leaf://towna:7422" }] }`），两边各配
JetStream domain（`jetstream { domain: towna }` / `townb`）。有了 domain，B 城就能用
`$JS.towna.API` 前缀寻址 A 城的 JetStream（实测：两边日志都报
`JetStream using domains: local …, remote …`）。

**必须用 `--config`（JSON），不能用 `--mirror` flag**：`nats stream add --mirror X` 只能表达
同一个域内的上游，跨域/跨 server 的 `external.api` 只有配置文件写得出；而且 flag 不与
`--config` 合并（实测：同时给 `--config` 与 `--max-age 168h` 时，配置文件赢、flag 被忽略），
所以 JSON 必须是**完整**配置，保留值以**纳秒**整数给出。

**镜像沿用上游的流名**：`mirror.name` 指上游流，本地流名取同一个名字。这样
`Config.streamFor(domain)` 在本城解析到的就是镜像流，**消费侧零改动**——ingress 的分片
过滤 pull consumer 直接读镜像（实测：`eventlognats.Reader` 以 shard 3 过滤读到 A 城两条
分片 3 的事实、分片 7 的不出现，ack 后第二次 poll 为 0）。镜像还自带 `Lag` / `Last Seen`
监控，删除重建会自动从上游追平（实测：重建后回填到 seq 1 与 3）。

**leafnode 会共享普通 subject（实测发现）**：B 城往 `agentos.plan.events.*` 直发时，消息也
落在 A 城同名流里。对 Mirror 无害（镜像不接收直发），对 Source 意味着本城写入可能被上游
再复制回来一次——不丢不坏，因为投递本就 at-least-once、消费者按 `(entity, seq)` 幂等，
但容量与预算要按"可能重复"算。**要让两个 cell 的普通 subject 完全隔离，需要另做
subject 前缀分城或账户隔离，本轮未做**（见 §10）。

用法（脚本见 §7）：

- **远端只读副本 / residency**：`AGENTFW_NATS_MIRROR_STREAMS="run.timeline"` +
  `AGENTFW_NATS_UPSTREAM_JS_DOMAIN=towna`。
- **多城聚合**：`AGENTFW_NATS_SOURCE_STREAMS="plan.events"`（可列多个域）。
- **双向互发**：Mirror 只读，所以是"各自镜像对方的 stream"。不要把"往镜像里发"当成回程
  ——镜像会拒绝，消息只会落在上游。

**加了一条路由之后怎么看历史事实**（回填 runbook）：ingress 的 consumer 会把"当前路由表
未匹配"的事实 ack 掉（否则一张空路由表的 consumer 会把域里的历史全部吞掉），所以新路由
默认只对之后的事实生效。要回填，用 NATS 自己的 reset 原语把**同一个 consumer** 拨回某个
序号，它会从头重放——投递按 `(entity, seq)` 幂等、router 的输入带 `event_id` 令牌，所以重放
安全（实测：reset 到序号 1 后 `Unprocessed Messages: 1`，生产 reader 再次读到同一条事实，
ack 后归零）：

```sh
# 1. 本城域流的第一个保留序号（重建 consumer 时的起点）
nats stream info <本城域流> -j | grep -A2 '"state"'      # 看 first_seq
# 2. consumer 名由宿主派生：agentos-ingress-<域>-<分片组>（见 §10 的宿主一行）
nats consumer ls <本城域流> --server "$NATS_URL"
# 3. 拨回起点，consumer 自己追平
nats consumer reset <本城域流> <consumer> --sequence=<first_seq> -f
```

要换的是 **DeliverPolicy 本身**（而不是回填点）才需要删 consumer 重建：`consumer edit`
不提供 deliver 参数，而新建 consumer 才会读 `DeliverAll` / `ByStartTime`。

## 7. 创建脚本

```
scripts/nats/create-streams.sh      # 本城事实流，幂等；可重复执行
scripts/nats/create-cell-links.sh   # 跨城复制（Mirror / Source），幂等
```

- `create-streams.sh` 由 compose 的 `nats-create-streams` 一次性服务调用，与
  `scripts/kafka/create-topics.sh` 同形。
- 幂等：先 `nats stream info` 探测，存在则跳过；不存在才 `nats stream add`。
- 环境变量：`AGENTFW_NATS_URL`（默认 `nats://nats:4222`）、`AGENTFW_NATS_SUBJECT_PREFIX`
  （默认 `agentos`）、`AGENTFW_NATS_MAX_AGE`（默认 `168h`）。
- `create-cell-links.sh` 额外要 `AGENTFW_NATS_UPSTREAM_JS_DOMAIN`（友城 domain），并按域
  分派：`AGENTFW_NATS_MIRROR_STREAMS` 建只读镜像、`AGENTFW_NATS_SOURCE_STREAMS` 把友城
  接进本城同名流（已存在则 `stream update`，否则 `stream add`）。它拒绝两种误用，
  因为两者都会悄悄毁掉真相：**对已有本地流做 mirror**（会替换掉本城事实）与
  **对已是 mirror 的流加 source**（一条流不能同时镜像与聚合）。

## 8. 运维要点

- **单二进制**，无 JVM、无 controller quorum。实测：镜像 42.1 MB、空闲 RSS 8.5 MiB
  （对照 Redpanda 687 MB / 522.4 MiB）。
- JetStream 需要存储目录：`nats-server -js -sd /data`；compose 里给命名卷。
- 单机足够当前量级；集群用 R3 流副本；跨城用 Mirror/Source 或 leaf node。
- 指标：`nats server report` / `/varz` / `/jsz`；重点看 **stream 的 Lag（Mirror）**、
  consumer 的 `num_pending`、`num_redelivered`。

## 9. 与 Centrifugo 的关系

Centrifugo v6 原生支持 `nats_jetstream` 类型的 async consumer，所以它**可以**直接消费我们
的 stream。但**UI 主路径不是它**：

- delta 走 Centrifugo 的 HTTP API（写入方直投、异步、按写序、fail-open）；
- 若要求"里程碑对浏览器不丢"，走 `centrifugo_outbox` + 它自带的 PG consumer（配置 + 一张表）。

**禁令**：不要把 Centrifugo 的 `broker.type` 设成 `nats`。v6 文档定性为
**"at-most-once PUB/SUB only"**——不提供 history/presence，换掉等于静默丢掉重连追赶。
见 panorama §7.9。

## 10. 迁移现状（诚实标注）

**port 与 NATS adapter 都已落地，Kafka 路径已删除**：

| 位置 | 现状 |
|---|---|
| `pkg/eventlog` | 传输中立的 port（`Record`/`ConsumedRecord`/`Batch`/`Reader`/`Publisher` + `Envelope` 契约）；`pkg/kafka` 已不存在 |
| `pkg/eventlog/nats` | JetStream adapter：同步等 `PubAck`、`Nats-Msg-Id` 去重、分片订阅、显式 ack、`MaxDeliver` 重投上限 + 可选 poison 处置（`PoisonRetry` / `PoisonDeadLetter`，后者带 `AgentOS-Poison-*` 头）；流未 provision 时返回 `ErrStreamNotFound`，宿主可据此等待而不是崩溃 |
| `internal/repo/outbox`（drainer） | 依赖 `eventlog.Publisher`；每域一个领取循环（conversation + run timeline） |
| `internal/repo/agentos/temporalrouter` | 依赖 `eventlog.Reader/Batch`；幂等 token 是信封的 `event_id`（不再是日志序号） |
| `internal/app/agentos_ingress.go` | **router 宿主**：按部署路由表推导消费的域，每域一个分片感知的 durable consumer + 一个 `temporalrouter` 循环；零路由则不启动。路由表是配置（`AGENTFW_INGRESS_ROUTES_JSON`），不是代码。集成套件 `TestCrossCityIngressDeliversFact` 锁定端到端：一条事实 → 路由 → Temporal 里以实体键为 workflow id 的执行（类型也断言），同一事实同时被投影 consumer 落库 |
| `scripts/nats/create-cell-links.sh` | **跨城复制**：按域建只读 Mirror 或 Source 聚合（`$JS.<友城 domain>.API`），拒绝两种会毁真相的误用 |
| `internal/repo/agentos/runprojection` | **读侧**：`LogProjector` 消费 run.timeline（分片订阅 + 落库后 ack，可重建）；旧的"搭 Centrifugo 便车"的投影已删除 |
| 投影写入侧 | 里程碑在**写入方**先落 Postgres（run_events + outbox 同事务），再发 Centrifugo；事实不再依赖 UI 通道 |
| `internal/repo/pipeline`（Redis WAL） | 已删除，**无补位组件**：不存在"先缓冲后落库"，也不存在 Postgres 当 warm 层（原 warm/cold 子系统与三张表一并删除） |
| `internal/repo/stream/kafka` | 已删除（含自研 push 网关） |

仍未落地的部分（不是"待迁移"，是目标形态里尚未施工的构件）：

- **cell 间 subject 隔离**：leafnode 会共享普通 subject（§6 实测），所以"本城写入不出城"目前
  靠"一个域一个写入城"的部署纪律；要做硬隔离需要按城分 subject 前缀或账户隔离。
- **域覆盖**：port 声明了 `run.timeline` / `conversation.events` / `plan.events` /
  `commands`；drainer 目前只注册了前两个里实际有 outbox 源的 conversation 与 run timeline。
  `messages` 域已取消：消息正文随 `TEXT_MESSAGE_END` 事实走 `run.timeline`（写入方累计
  delta、事实带完整文本，与 `TOOL_CALL_RESULT` 带全量结果对称），不再有独立的消息事实源
  ——`agentos.messages.>` 这条流从目标形态中移除。
- **`commands` 生产者**：域与流都已声明/预留，生产者属调用方（脚本、非 Temporal 系统、
  未来的 UI 削峰队列），本轮不建。
