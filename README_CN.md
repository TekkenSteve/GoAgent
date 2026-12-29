# GoAgent

> **GoAgent** 是一个基于 Temporal 和 PostgreSQL 构建的开源 **Agent 长任务耐久控制平面**。接入你自己的 Agent 运行时——通过同一套 API 提交任务、对高危操作设置人工审批门禁、扛住 `kill -9` 进程崩溃并全程追踪执行事实。

[![Web Framework](https://img.shields.io/badge/Fiber-Web%20Framework-blue)](https://github.com/gofiber/fiber)
[![Workflow Engine](https://img.shields.io/badge/Temporal-Workflow%20Engine-blue)](https://temporal.io/)
[![Event Backbone](https://img.shields.io/badge/NATS%20JetStream-Event%20Backbone-blue)](https://nats.io/)
[![SQL Compiler](https://img.shields.io/badge/sqlc-Type--Safe%20SQL-blue)](https://sqlc.dev/)
[![Database Migrations](https://img.shields.io/badge/golang--migrate-Schema%20Updates-blue)](https://github.com/golang-migrate/migrate)
[![Logging](https://img.shields.io/badge/ZeroLog-Structured%20Logging-blue)](https://github.com/rs/zerolog)
[![Metrics](https://img.shields.io/badge/Prometheus-Metrics%20Integration-blue)](https://github.com/ansrivas/fiberprometheus)

## 你能得到什么

- 🛡 **耐久的 run 与 plan** —— 跨三天的对话扛得住宕机、发版和长等待；生命周期在工作流里，不在内存里。
- 🔌 **任意 Agent 后端** —— LangGraph、Claude Agent SDK、OpenAI Agents SDK、DeepSeek Harness（DSH），或任何 HTTP/gRPC/Temporal 服务，收在同一个契约后面（[`external-backend-contract.md`](docs/architecture/external-backend-contract.md)）。
- 🚦 **受治理的行动** —— 高危工作先过 dry-run、风险评估、审批、执行、补偿，才碰到真实世界。
- 🧾 **经得起盘问的审计** —— 决策、证据、执行者、理由落进哈希链、防篡改的账本。
- 📺 **内建流式** —— SSE 上的实时进度；大载荷留在 claim-check 存储，从不撑爆工作流历史。
- 💳 **Bifrost 大模型/MCP 中枢与不可变用量事实** —— 模型路由、价目表与 MCP 代理交给独立的 [Bifrost](docs/architecture/bifrost-llm-hub.md)，GoAgent 记录防篡改 `usage_facts` 并对高危 MCP 工具注入审批门禁（[`mcp-hub.md`](docs/architecture/mcp-hub.md)）。
- 🧩 **可选平台中枢开箱即用** —— [OpenFGA](docs/architecture/openfga-authz.md) ReBAC 权限中心、支持 4 级权限与下一轮写时复制（CoW）热同步的 [Skill Hub](docs/architecture/skill-hub.md)（含签名加密 `.agpkg` 包）、零 AI 喧宾夺主的 [IM 中心](docs/architecture/im-center.md)（`Koishi + Satori` / `octop-gateway` 群/私聊绑定与互动审批卡片）。
- 🏢 **端到端多租户** —— account/project 隔离一直强制到 fail-closed 行级安全策略（RLS）。

## 快速开始

需要 Go 1.26+、Docker 和 Docker Compose。

### 1. 运行 5 分钟崩溃恢复与审批演示（仅需 Postgres + Temporal）

无需 LLM API Key、无需 Redis / Centrifugo / NATS。一条命令在隔离端口拉起最小栈（Postgres + Temporal + 外部 Python 演示 Agent），启动 GoAgent，提交耐久 Run 和高危 Governed Action，**在运行中途直接 `kill -9` 杀掉 GoAgent 进程**，重启全新进程，验证同一个 `run_id` 与待审批门禁完整存活，审批放行并恢复跑完：

```sh
make quickstart-demo
```

实测输出（[`examples/quickstart-crash-recovery`](examples/quickstart-crash-recovery/)）：

```text
=== PHASE 1: Submit Durable Agent Run & High-Risk Governed Action ===
  [1] Run accepted     : run_id=incident-run-1796824699190 state=created
  [2] Step 1 durable   : run_id=incident-run-1796824699190 state=waiting_input completed_steps=1
  [3] Action gated     : action_id=action-restart-1796824699190 state=waiting_approval approval=pending
  [4] Gate enforced    : unapproved execution rejected (HTTP 400)

=== CRASH INJECTION: kill -9 136292 (SIGKILL) ===
    Confirmed: PID 136292 is dead (HTTP connection refused; all in-memory state lost).

==> Restarting GoAgent server (NEW PID=136423, was 136292)

=== PHASE 2: Verify Survival After SIGKILL, Approve & Complete ===
  [5] Run survived     : run_id=incident-run-1796824699190 state=waiting_input completed_steps=1 (step 1 NOT re-run)
  [6] Action survived  : action_id=action-restart-1796824699190 state=waiting_approval approval=pending
  [7] Operator approved: action_id=action-restart-1796824699190 state=ready approval=approved
  [8] Action executed  : action_id=action-restart-1796824699190 state=executed execution=succeeded
  [9] Run resumed      : run_id=incident-run-1796824699190 state=waiting_input completed_steps=2

[PASS] Run and approval gate survived SIGKILL and completed cleanly.
```

### 2. 接入你自己的外部 Agent（Python AI SOC 演示，零内置 LLM）

以纯控制平面模式运行 GoAgent，直接管控外部 Python HTTP Agent（[`examples/http-backend/python-soc-agent`](examples/http-backend/python-soc-agent/)）—— 仅需 Postgres + Temporal，零 Redis / Centrifugo / NATS，且无需配置内置 LLM：

```sh
make byo-agent-demo
```

### 3. 完整本地开发栈

单节点开发时 Redis、Centrifugo 和 NATS JetStream 均为可选（URL 留空即降级为进程内默认实现）。启动完整多进程栈：

```sh
# 一次性：生成开发凭据（.env）。没有它栈拒绝启动，仓库也不自带任何凭据。
make dev-secrets

# 启动完整依赖：Postgres、Redis、NATS JetStream、Centrifugo、Temporal
make compose-up

# 运行应用（以 migrate 标签构建并应用迁移）
make run
```

- REST API：`http://127.0.0.1:8080` —— [`/healthz`](http://127.0.0.1:8080/healthz)、[`/metrics`](http://127.0.0.1:8080/metrics)、[`/swagger`](http://127.0.0.1:8080/swagger)
- 可选平台中枢：`make compose-up-gateway`（Bifrost 大模型 + MCP 中枢 `:8088`）、`make compose-up-authz`（OpenFGA `:8085`）、`make compose-up-im`（Koishi + Satori IM 控制台 `:5140`）
- Docker 核心栈（自动迁移）：`make compose-up-all`
- 一键拉起全套（应用 + 迁移 + Bifrost + OpenFGA + Koishi IM）：`make compose-up-full`
- 集成测试（容器网络内）：`make compose-up-integration-test`

## 问题

事情总在凌晨三点前后以同样的方式落地：模型调了你的支付工具，pod 在 run 中途重启，频道里在问 Agent 到底对数据做了什么——而没有人能证明。

模型是产品的一层，不是产品本身。模型升级让这一层免费变强——而它周围的一切原封不动。一个核心环节包含长时 AI 工作的产品，仍然必须用工程回答：进程跑到一半挂了怎么办、跨三天的对话怎么活过重启、那次工具调用是谁批准的、Agent 究竟对我的数据做了什么、花了多少钱。

每个 AI 产品团队都在手搓同一套不性感的机器来回答这些问题——run 生命周期、抗宕机的任务队列、工具分发、进度流式、artifact 存储、审计轨迹、用量计量。这套机器对产品一无所知：一个抽认卡工坊和一个安全运营平台需要*相同*的那一半，不同的只是各自的名词。

五个分布式系统问题，每一个都被不确定性推理放大：

| 生产问题 | Agent 带来的放大 | 系统必须承担的 |
|---|---|---|
| 长时运行 | 对话、审批、观察周期跨天跨月 | 耐久等待、定时器、宕机恢复 |
| 外部副作用 | 模型*一定会*调你的付款和通知工具 | 幂等、重试、补偿、审批门 |
| 不确定决策 | 同一目标，多条推理路径 | 策略门、预算、决策留痕 |
| 多主体协作 | 团队、Agent、人同时在场 | 契约、隔离、授权 |
| 持续演进 | prompt、工具 schema、策略漂移 | 版本化 schema、可控迁移 |

GoAgent 就是这套机器的产品化。LLM 负责不确定的认知步骤；耐久工作流负责围绕它的确定的生命周期与治理。

## GoAgent 是什么

```mermaid
graph TB
    subgraph PRODUCTS["你的产品 —— 任何领域"]
        direction LR
        P1["抽认卡工坊<br/>（对话驱动的卡片制作）"]
        P2["安全运营平台"]
        P3["开发工具 · 游戏 · 任何<br/>有长时 AI 工作的东西"]
    end

    subgraph AGENTOS["GoAgent / AgentOS"]
        CP["Agent 控制平面<br/>runs · plans · signals · capabilities"]
        PP["耐久流程平台<br/>resources · ledger · governed actions · worksets"]
        NX["Nexus API<br/>跨服务的耐久操作"]
    end

    subgraph STATE["耐久性与事实"]
        T["Temporal<br/>状态 · 定时器 · 重试 · 恢复"]
        N["NATS JetStream<br/>事务性 outbox → 投影 · 镜像"]
        P[("Postgres<br/>账本 · 哈希链审计 · 投影")]
    end

    subgraph BACKENDS["Agent 后端"]
        LG["LangGraph · ADK · OpenAI<br/>Agent 运行时"]
        DSH["DeepSeek Harness（DSH）<br/>编码 Agent harness"]
        EXT["任意 HTTP · gRPC ·<br/>外部 Temporal 服务"]
    end

    PRODUCTS -->|"引擎中立契约<br/>agentos/core · control · process"| AGENTOS
    CP --> BACKENDS
    PP --> STATE
    NX --> T
```

三个决定撑起整个设计：

- **你的名词归你。** 领域工作以泛型 `ResourceRef` 进入——对 AgentOS 来说，一个卡包和一个安全事件是同一种原语。它永远不学你的领域模型，你的产品也永远不碰它的内部：公共契约（`agentos/core`、`agentos/control`、`agentos/process`）不 import 任何执行引擎，由 `make check-import-boundary` 锁死。
- **控制平面管编排，后端管执行。** GoAgent 启动、发信号、控制和观察*后端持有*的 run，并把它们编排成跨后端的耐久 plan。后端可以是 LangGraph / ADK 服务、DeepSeek Harness（DSH）运行时，或任何 HTTP/gRPC/Temporal 服务——它内部的图、步骤、工具都留在它那里。
- **大载荷永不进入工作流历史。** prompt、工具 I/O、证据存在外部存储，以 claim-check 引用进入；工作流只保留状态、命令和引用。已提交的事实从事务性 outbox 流向 JetStream，供给投影、镜像和分析；REST、MCP、控制台读的是 Postgres 读模型，从不打高频 workflow query。

## 一个事件的一生

数据平面是事实的单向流动。跟着一条已提交的事实走完全程：

1. **一个 run 在执行。** 外部后端——LangGraph、DSH 或任何 HTTP/gRPC/Temporal 服务——做认知工作。大载荷（prompt、工具 I/O、证据）按 claim-check 存进外部存储；工作流历史只保留状态、命令和引用。
2. **事实与状态同事务提交。** 领域把事件和它所描述的状态写进*同一个* Postgres 事务的 outbox。提交与发布之间崩溃也什么都不丢：事实已经耐久。
3. **唯一的 drainer 发布它。** 每个部署一个发布者，把 outbox 记录变成 JetStream 记录——带版本号的 envelope、稳定的 event id（重投递按它去重）、entity ref（排序分片）和租户归属。
4. **投影把它消费回来。** 一个 durable consumer 把日志重放进 Postgres 读模型。run 时间线可以只凭日志重建；重建的表靠重放愈合，而不是重新发布。
5. **读取方永不触碰工作流。** REST、MCP、控制台查询 Postgres 读模型；UI 增量单独走 SSE/Centrifugo，从不进入 stream。

扩展点从这个形状里自然掉出来：分析引擎只是第 2 个 consumer。当跨 run 聚合超出 Postgres 的舒适区——百万级 run 的成本核算、审计取证、评测指标——一个 ClickHouse sink 以自己的 durable 名字订阅同一条日志，从最旧的保留记录回填。生产者永远不知道它存在。唯一值得趁早定的决策是日志的 retention：stream 的限制是每一个消费者——现在的和未来的——重放所依赖的契约。

骨干网按部署可选——URL 留空时服务照常运行，只是没有事实日志；往 outbox 入队的领域不受影响。

## 实际案例

[Kardcraft](https://github.com/TekkenSteve/Kardcraft)——一个面向间隔重复的对话式抽认卡制作产品——运行在这个设计上：它的 LangGraph 卡片生产图是一个 AgentOS 后端；它的 Go 任务编排器是 `agentos.PlanRuntime` 的下游消费者。边界有多干净，一句话可以度量：编排器的 AgentOS 适配器按其自身契约，是*唯一知道 AgentOS 类型的 Kardcraft 包*。

## 保证清单

平台评审者真正会逐条核对的东西：

- **耐久** —— run 和 plan 扛得住宕机、发版和跨天等待；Nexus 上的 `run.status` 是有界陈旧度快照（≈5s），从不阻塞调用后端。
- **后端无关** —— LangGraph、ADK、DeepSeek Harness（DSH）、HTTP、gRPC、外部 Temporal 的 run 在同一契约后面；批量条目由 capability 上界约束，不会爆成几千个 plan 节点。
- **受治理** —— 高危工作走 dry-run、风险评估、审批、执行、取消、补偿（`GovernedActionRuntime`），绑定不可变调用内容并做原子状态转换；外部副作用幂等性仍取决于目标系统支持。
- **可审计** —— 决策、证据引用、执行者、理由进入账本；审计日志哈希链化、防篡改。
- **可计量与计费** —— 通过 `/v1/agentos/usage-facts` 记录不可变 `usage_facts`，多厂商模型路由、价目表与计费引擎委托给 [Bifrost](docs/architecture/bifrost-llm-hub.md) 或宿主财务系统。
- **多租户** —— account/project 维度端到端强制，包括 schema 里的行级租户键。
- **引擎中立** —— 公共契约零 Temporal import；Temporal 只存在于 `agentos/temporal` 适配器里，可以整体更换而不动任何消费者。
- **互操作边缘** —— `cmd/agentos-plan` 校验 plan、产出 JSON Schema 创作契约，并以 [Serverless Workflow](https://serverlessworkflow.io/) 作为交换格式导入导出。

## 定位

Agent 技术栈的每一层都在风口上。它们解决的是不同的问题：

| 类别 | 例子 | 服务单位 | 优化目标 |
|---|---|---|---|
| 陪伴型 Agent | OpenClaw（🦞 龙虾）、Hermes（爱马仕）、Muse、Cue、Grokbot | 一个人的注意力 | 人格、个人上下文、聊天渠道 |
| 自主任务产品 | Manus | 一个任务交付物 | 厂商沙箱里的端到端完成 |
| 编码 Agent harness | DeepSeek Harness、Claude Code、Codex | 一个开发者的会话 | Agent 循环：工具、沙箱、评审 |
| Agent 框架 | LangGraph、CrewAI | 你这个应用的代码 | 构建一个 Agent 应用 |
| **GoAgent（AgentOS）** | **本仓库** | **一个产品的 Agent 工作负载** | 耐久、治理、审计、计费、多租户——作为产品自己拥有的平台 |

**GoAgent 算 harness 吗？** 不算。harness 是*单个* Agent 循环的驾驶舱——为一个终端前的开发者驱动工具、沙箱和评审。GoAgent 是*众多*后端持有 run 的空管系统——面向整个工作负载的生命周期、治理与审计。二者是组合而非竞争：harness 构建的 Agent（或任何 HTTP/gRPC/Temporal 服务）作为一个后端接入控制平面——LangGraph 和 OpenCode 式运行时现在就是这么接进来的。GoAgent 也不是你在进程内编码的框架——它是你的产品*使用*的基础设施，通过 REST、Go 内嵌或纯类型契约接入。

## API 一览

REST 按 `/v1` 版本化；完整参考见 [`/swagger`](http://127.0.0.1:8080/swagger)。形状如下：

| 领域 | 代表端点 |
|---|---|
| Runs | `POST /v1/agentos/runs` · `GET /runs/{id}/status` · `GET /runs/{id}/attempts` · `POST /runs/{id}/control` · `GET /runs/{id}/commands` |
| 耐久 Plans | `POST /v1/agentos/plans` · `GET /plans/{id}/status` · `GET /plans/{id}/events`（SSE）· `GET /plans/{id}/audits` · `GET /plans/{id}/artifacts/{id}` |
| 创作工具 | `GET /v1/agentos/plans/schemas/{kind}` · `GET /v1/agentos/plans/author` · `cmd/agentos-plan`（validate / schema / Serverless Workflow 导入导出） |
| 计量与 MCP 中心 | `POST/GET /v1/agentos/usage-facts` · `POST/GET/DELETE /v1/agentos/mcp/profiles` · `POST /v1/agentos/mcp/profiles/{id}/evaluate` |
| Skill Hub 与 `.agpkg` | `POST /v1/agentos/catalog/skills/releases` · `POST /import` · `PUT /bindings` · `POST /bindings/{id}/rollback` · `GET /manifest`（ETag 304）· `GET /blobs/{sha256}` |
| IM 中心 | `POST/GET /v1/agentos/channels/instances` · `PUT/GET/DELETE /bindings` · `POST /inbound` · `POST /approvals/callback` · `GET /audits` |

## 项目结构

一个小的公共 **AgentOS 边界** + 适配器 + 应用外壳。`internal/` 下的实现包不是公共契约。

```text
公共端口（引擎中立，零 Temporal import）
  agentos/core          # signals、controls、events、artifacts、tools、errors
  agentos/control       # run 与 plan 契约、capabilities、backend refs
  agentos/process       # resources、ledger、governed actions、batches、projections
  agentos/platform      # 需要两个平面时的组合门面
  agentos/conversation  # threads → runs → messages：可内嵌的会话库
  agentos/stream        # 流式数据面契约

默认适配器
  agentos/temporal   # Temporal + Postgres + Redis + artifact store
  agentos/nexusapi   # 版本化的 Nexus 服务契约

应用外壳（非公共）
  internal/controller   # REST 传输
  internal/usecase      # 应用用例（含 mcp、skill、channel、eventing、billing）
  internal/repo         # 纯持久化仓储（sqlc 优先 Postgres、内存、outbox）
  internal/adapter      # 出站适配器（http/grpc/dsh/temporal 后端、artifact 存储、流总线）
  internal/authz        # 租户隔离与 OpenFGA ReBAC 授权器
  internal/temporal     # Temporal 客户端与 Worker 引导
  internal/app, cmd/    # 装配与入口（含 agentos-migrate、agentos-plan、agentos-pack）
  pkg/agpkg, skillsync  # 可复用的 .agpkg v1 编解码器与 3 档 CoW 同步库
```

两条规则保持边界诚实：`agentos/control` 永不 import `agentos/process`（Agent run 不懂业务语义）；`agentos/process` 永不 import `agentos/control`（耐久流程离开 Agent 执行也存在）。SQL 放在 `internal/repo/persistent/queries/*.sql`，由 `make sqlc` 编译成类型安全的绑定——没有 ORM，没有运行时拼 SQL。

## 使用方式

1. **独立服务器** —— 把 GoAgent 当服务跑，你的产品通过 REST 控制面对接。
2. **Go 库内嵌** —— import AgentOS 边界，用默认适配器启动：

```go
import (
    agentos "github.com/TekkenSteve/GoAgent/agentos/control"
    agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
    "github.com/TekkenSteve/GoAgent/migrations"
)

host, _ := agentostemporal.OpenEmbeddedHost(ctx, pgURL,
    agentostemporal.WithEmbedModules(migrations.ModuleControl, migrations.ModuleGovernance, migrations.ModuleRLS),
    agentostemporal.WithEmbedAutoMigrate(true),
    agentostemporal.WithEmbedTemporal("127.0.0.1:7233", "default"),
    agentostemporal.WithEmbedHTTPBackend(agentostemporal.HTTPBackendConfig{
        Name: "python-soc-agent", Endpoint: "http://127.0.0.1:18090",
    }),
)
defer host.Close()

status, _ := host.Runs.Start(ctx, &agentos.RunSpec{ /* … */ })
```

3. **只用公共类型** —— import `agentos/core` 和 `agentos/control` 获取共享契约。

每种模式都有可运行示例，在 [`examples/`](examples/)（REST、embed、types）。

## 开发

```sh
make sqlc                # 重新生成类型安全的 SQL 绑定（query/schema 变更后必跑）
make swag-v1             # 重新生成 Swagger 文档
make mock                # 重新生成 gomock mocks
make test                # 单元测试（-race）
make compose-up-integration-test   # 容器网络内的集成套件
make linter-golangci     # lint
make check-import-boundary        # 强制公共契约引擎中立
make check-workflow-determinism   # Temporal workflow 确定性
```

配置遵循 12-factor，只用环境变量——见 [config/config.go](config/config.go) 和 [.env.example](.env.example)。迁移组织在 [`migrations/`](migrations/) 下的七个独立、零外键、schema 无关的嵌入式模块中（`control`、`governance`、`conversation`、`metering`、`catalog`、`channel`、`rls`），各自维护独立的 `schema_migrations_<module>` 版本表，宿主应用可按需安装所需模块（`AGENTOS_MIGRATION_MODULES` / `cmd/agentos-migrate`）。链路追踪 OpenTelemetry（`TRACING_ENABLED`），指标 Prometheus，日志 zerolog。架构红线、编码规范与 PR 清单见 [CONTRIBUTING.md](CONTRIBUTING.md)，架构演进与 P3 平台中枢文档见 [docs/architecture/refactor-roadmap.md](docs/architecture/refactor-roadmap.md)。

## 展望

- **内核只是细节。** 公共契约从不提及执行引擎；Temporal 活在一个适配器里。换一个耐久内核，不用动任何消费者。
- **承诺取代轮询。** Nexus 面向耐久跨服务操作生长：通过显式幂等与对账在崩溃中保持数秒或数天，而不是各自造状态轮询。
- **事实单向流动。** 事务性 outbox → JetStream 骨干成为唯一正道的事实源：投影、镜像、分析、重放都来订阅；UI 增量单独走 Centrifugo，永不进入 stream。
- **MCP 作为工具通用语。** 外部 MCP 网关（[Bifrost / ContextForge](docs/architecture/mcp-hub.md)）配合 GoAgent 的租户级 MCP Profile 与审批门禁；capability 与 artifact-schema 目录是版本化的 JSON Schema——这是 Agent 市场在拥有 Agent 之前先需要的地基。
- **Agent 即公用事业。** 终局是像用电一样使用 Agent 工作：账本计量、审计链防篡改、governed action 圈定边界——以基础设施应有的方式无聊。

## 参考

- [Temporal](https://temporal.io/) · [NATS JetStream](https://nats.io/) · [Centrifugo](https://centrifugal.dev/) · [sqlc](https://sqlc.dev/)
- [Clean Architecture](https://blog.cleancoder.com/uncle-bob/2012/08/13/the-clean-architecture.html) · [The Twelve-Factor App](https://12factor.net/)

## 许可证

MIT License —— 见 [LICENSE](LICENSE)。
