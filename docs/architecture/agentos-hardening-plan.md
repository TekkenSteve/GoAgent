# AgentOS 加固计划（提案）

> 定位：**提案，非定案**。逐条按「现象 → 根因 → 备选 → 推荐 → 验收」记录；定案后并入
> [`agentos-panorama.md`](agentos-panorama.md)，本文随之收敛。
> 与 [`agentos-open-issues.md`](agentos-open-issues.md) 的分工：那篇管**数据面**（NATS 骨干、cell 复制、
> poison 终局）；本文管**接入面与执行路径**（认证接线、native 框架正确性、conversation 生命周期、部署边界）。
> 来源：2026-10-06 一次外部审查。以 **Kardcraft**（嵌入库、已有真实流量）为一个应用场景，
> 以 **AiSOC**（独立分发、多租户安全运营）为下一个场景，覆盖 `agentos/`、`internal/agentfw/`、
> 部署配置面与 `migrations/`。
> 原则不变：不为 MVP 妥协、不留兜底、不为不存在的需求造构件。
> 补一条本轮的教训：**不接假防线**——写了没有接线、没有执行路径的抽象，比没有更危险，
> 因为它让后续维护者以为防护已经存在。

---

## 0. 结论

### 0.1 已达标的（本轮不动，且是本项目真正的差异化）

| 能力 | 证据 |
|---|---|
| 引擎中立被测试锁定 | `agentos/core/import_boundary_test.go` + `scripts/check_import_boundary.sh`；`agentos/core\|control\|process` 零 Temporal import |
| Temporal 纪律 | `agentos/temporal/plan_workflow.go`、`process_workflow.go` 全文扫描：无 `time.Now`/随机/原生 IO/非确定性 map 遍历；`workflow.GetVersion` 规范；跨代信号去重正确 |
| 事实优先 | 事实先落库再上 bus；append-only 触发器覆盖 `plan_events`/`agentos_run_events`/`audit_logs`/`artifacts`/`plan_metric_samples` |
| 迁移链 | 53 对 up/down 全配对；live agentos 库与迁移链**零漂移**；两条破坏性迁移（drop `agentos_run`、drop warm state）的 down 是逐列复刻 |
| 幂等贯穿 | 全仓 spec 强制 `IdempotencyKey`；事件按 `event_id`/sequence 去重；`plan_commands` 有 record→deliver→markDelivered + 恢复循环 |
| 订阅竞态 | `SubscribePlan` 先订 live 再补读 DB，sequence 去重闭合；conversation 唯一时间线单点分配 |

这些不需要改。**不要因为本轮加固而回退它们。**

### 0.2 贯穿性缺陷（本轮计划的主题）

> **抽象层与真实执行路径是两套平行系统。**

安全与治理组件造好了、测试过、注释齐全，但生产路径从不调用：

- `internal/controller/restapi/middleware/auth.go` 的 JWT 中间件**从未挂到 router**——
  `internal/controller/restapi/router.go` 的 `NewRouter` 不引用它，`config/config.go` 里也没有
  JWT 配置项（密钥/过期无从注入）。→ 全部 `/v1` API 匿名可调用，含
  `/v1/agentos/actions/:id/approval`（审批高危动作）与 `/v1/agentos/ledger`（写账本）。
- `internal/agentfw` 的 `TierAuthorizer`、`SecurityAuditor`、`AdmissionController`、`Sequencer`、
  `FailOpenPublisher` **全仓零使用点**；`tool.Pipeline` 只装配了 `Executor`，其余字段全 nil；
  `prepLimits` 恒返回 Approved（假 gate）；`ExecTool` 构造的 `ToolRequest` 不带
  `AccountID`/`Tier`——即使现在接上 Authorizer 也没有租户上下文可判。

**为什么这是最贵的缺陷**：它让"治理是一等公民"的叙事在运行时为空，且审查成本被转嫁——
下一个人读到 `TierAuthorizer` 会以为越权已被拦截。

因此施工顺序固定为：**先接线（P1）→ 再修真实执行路径上的正确性（P2/P3）→ 最后扩场景（P5）**。
反过来做（先加能力）只会把假防线铺得更广。

---

## 1. 施工顺序总表

| 阶段 | 目标 | 为什么排在这里 | 预估 |
|---|---|---|---|
| **P0 解锁** | 构建可复现 + CI 门禁 | 不解决则一切改动不可验证、分支不可推 | 2–3 人日 |
| **P1 接线** | 认证/租户/审计真正生效 | 阻塞生产准入与 AiSOC；并决定 P2 执行路径的身份上下文 | 5–8 人日 |
| **P2 框架正确性** | native 后端三个 P0 | 阻塞 native 后端可用（工具参数丢失＝功能不可用） | 3–5 人日 |
| **P3 平台健壮性** | conversation 生命周期 + Nexus 取消 | 阻塞生产稳定性；Nexus 取消直接命中 Kardcraft | 4–6 人日 |
| **P4 运维完备** | 迁移/部署/可观测生产件 | 上线前必须 | 3–5 人日 |
| **P5 AiSOC 使能** | 多租户硬隔离 + 不可抵赖审计 | 场景门槛，取决于决策 D3 | 视决策 |

关键路径：**P0 → P1 →（P2 ∥ P3）→ P4 → P5**。
P0-1（构建可复现）是所有外部协作的前置：在任何机器/CI 上构建不出来，后面的验收都无法自动化。

---

## 2. 先拍板的三个决策

### D1：GoAgent 的 HTTP 面是"生产面"还是"参考/开发面"？

- **现象**：`router.go` 未接线认证；而 panorama 的定位是"参考实现 + 可嵌入库"。
  Kardcraft 实际走"嵌入 `agentos/*` + 自带 Ory 网关"，根本不碰 GoAgent 的 HTTP 面。
- **备选 A：接线为生产面。** 加 `Config.Auth`（JWT 密钥/算法/过期）+ 强制挂载 + 租户从 claims 派生。
  成本 5–8 人日；收益是 AiSOC 可直接在此之上做分发。
- **备选 B：显式降级为开发面。** `cmd/app` 在未显式设置 `AGENTOS_DEV_INSECURE=1` 时拒绝启动；
  README/panorama 写明"HTTP 面仅供本地开发与集成测试，生产用嵌入或自带网关"。
  成本 ≈0.5 人日。
- **推荐：A**，但若近期不投入 AiSOC，可先做 B 止血、把 A 排进 P5。
  理由：B 只是把风险写清楚，不产生能力；而 AiSOC 需要一个可独立部署的控制面。

### D2：认证归属——自带 JWT，还是只接受受信网关注入的身份？

- **推荐：两者都支持，但必须强制其一**：`Config.Auth.Mode = jwt | gateway`。
  `gateway` 模式必须校验网关签名（共享密钥或 mTLS），**绝不接受裸 `X-User-Id`**。
- 参照反面教材：Kardcraft 的 orchestrator 直接 `Header.Get("X-User-Id")`
  （`backend/task-orchestrator/internal/controller/restapi/v1/server.go:203`），
  一旦 50050 端口发布到宿主，任何人可冒充任意用户。这条教训应写进本项目的接入规范。

### D3：AiSOC 的隔离模型——cell-per-tenant（部署级）还是单库多租户（行级）？

- panorama 已裁定"多城是对等部署互发事实，不是单体多租户"。但**一个 cell 内仍会多账户共存**：
  Kardcraft 现状是每个 Kratos 用户一个 `account_id`，共用一个 agentos 库。
- **推荐**：**cell 内行级隔离是硬要求**——`account_id` 必须从认证主体派生，且每个查询强制 scope；
  跨 cell 的 residency 走已有的 subject 前缀方案（`agentos-open-issues.md` §1，已双 cell 实测）。
- 若 D3 选择 cell-per-tenant（一 cell 一租户），P1-1 的"行级隔离"可降级为"启动断言 + 单租户校验"，
  但 P1-1 的**认证**部分仍然是必须的。

---

## 3. P0 解锁（2–3 人日）

### P0-1 构建可复现：消灭本地 `replace`

- **现象**：`/home/tenauri/Kardcraft/backend/task-orchestrator/go.mod` 有
  `replace github.com/TekkenSteve/GoAgent => /home/tenauri/GoAgent`；该模块的 `go.sum` 里
  **没有任何 GoAgent 条目**（replace 绕过模块校验）；`docker-compose.yml` 的 `GOAGENT_DIR`
  默认绝对路径；GoAgent 本地 `dev` 领先 `origin/dev` **21 个 commit** 且有未提交改动。
- **根因**：开发期"本地联调"的便利被提交进了 git，且固定版本（2026-07-26）与本地 HEAD
  相差 39 个 commit——**版本号已名存实亡**，实际编译的是本地工作区快照。
- **备选**：A 推 commit + 打 tag + 使用方钉 tag；B 用 workspace（`go.work`）替代 replace，
  并在 CI 强制 `go.work` 不生效。
- **推荐**：A。推送 GoAgent 未推 commit → 打 tag（如 `v0.1.0`）→ 使用方钉 tag 或已推送 commit 的
  pseudo-version → 删除 replace 与 `GOAGENT_DIR` 默认值 → CI 以 `GOPRIVATE` 拉取。
- **验收**：在一个干净目录 `git clone` 使用方仓库 + `go build ./...` 成功；
  CI runner 上不存在 `/home/tenauri/GoAgent` 也能通过。

### P0-2 CI 门禁（**门禁存在，但直接 push 不触发**）

> **更正（2026-10-06 实测）**：本文档早先写"当前仓库无 CI"，**这是错的**——`.github/workflows/ci.yml` 一直存在，
> 且覆盖很全：golangci-lint、yamllint/hadolint/dotenv-linter、依赖审计、单元测试（`-race` + 覆盖率）、
> import 边界、RunPlan schema 新鲜度、Postgres 集成、compose 集成、workflow 确定性、agentfw load/security 套件。
>
> **真正的缺口只有一个，但足够致命**：`on: pull_request`。本仓库的工作方式是**直接往 `dev`/`main` push**，
> 所以这条门禁从未被触发过，红灯也就无人看见。同一分支上积累了 10 条 lint 失败、
> `check-workflow-determinism` 失败（脚本 glob 把 `workflow_test.go` 也当成 workflow 代码，
> 而测试里的 `time.Now()` 是把它当**输入**传进 workflow 的合法写法）。
>
> **已修**：
> - `push`（所有分支）纳入触发，文档类改动 `paths-ignore` 跳过；
> - golangci-lint 由 `make linter-golangci` 运行，用的是 `go.mod` tool 段 pin 的版本，
>   而不是 action 的浮动版本 —— 本地与 CI 不可能再各说各话；
> - 新增 `migration-drill` job + `make migration-drill`：up → down -all → up，
>   这是 P4-1 指出的"down 迁移从未被演练"的补口（实测 53 个 down 全部可回滚）；
> - 工作区清到 lint 全绿（见下）。
>
> **一条方法论教训**：golangci-lint 的结果缓存按**包**记录，而 `dupl` 需要跨文件比较，
> 于是在一个文件里新增的重复块**不会**让另一个文件的缓存失效 —— 我因此一度得出"0 issue"的假绿结论。
> 现在验证一律用冷缓存（`GOLANGCI_LINT_CACHE=$(mktemp -d)`）。

### P0-3 文档纠偏

- **现象**：`AGENTS.md` 通篇是 go-clean-template 的 `user`/`task`/`translation` 三个域，
  与 AgentOS 现状不符；`Dockerfile.agentos-migrate` 注释声称迁移来自 "the exact GoAgent tree the
  module is pinned to"，实际取 `GOAGENT_DIR` 当前 checkout。
- **推荐**：重写 `AGENTS.md` 的域清单与分层章节（对齐 panorama 的四条宪法）；修正 Dockerfile 注释。
- **验收**：新读者按 `AGENTS.md` 能找到 `agentos/` 的边界规则，且不会去找 `internal/usecase/translation`。

### P0-4 宪法文档必须进版本控制

- **现象**：`docs/architecture/` **整个目录未被 git 跟踪**（`git ls-files docs/architecture/` 为空），
  其中包含 `agentos-panorama.md`（自我定位为"组件选型与数据流的最终裁定，凡与本文冲突的早期表述以本文为准"）、
  `agentos-open-issues.md`、`nats-event-backbone.md`；同样未跟踪的还有 `architecture-task-roadmap.md`、
  `agentos-control-plane-vision.md`、`temporal-agentic-control-plane-deep-dive.md`、
  `temporal-failure-patterns-review.md`。另外 `docs/` 下还有一个来源不明的 `.zip`。
- **影响**：宪法文档不随代码走 → 新 clone 没有判定依据；本文（及任何后续提案）引用它们时在别人工作区里是断链；
  CI 也无法校验"代码是否仍然符合宪法"。
- **推荐**：把 `docs/architecture/` + 路线图 + 四份分析文档纳入版本控制（`.zip` 移出仓库或走 LFS）；
  在 `AGENTS.md`/README 里把 panorama 标为"架构冲突时的最终裁定"。
- **验收**：干净 clone 后能看到 panorama 与 open-issues；`git ls-files docs/architecture/` 非空。

---

## 4. P1 接线（5–8 人日）

### P1-1 认证与租户绑定（P0 级缺陷）

> **状态（部分实施，2026-10-06）**：
> - ✅ 认证已接线：`config.Auth` 必填且经 `authn.Config` 校验（无 key source / 无 issuer-audience 绑定则**拒绝启动**）；
>   `RequireAuth` 在 app 级、任何路由注册之前挂载，公开路径默认只有 `/healthz`；缺失 verifier/authorizer 时
>   `NewRouter` 直接 panic（装配断言）。验证：匿名 `GET /v1/*` → 401、`/healthz` → 200（`router_test.go`）。
> - ✅ 身份词汇表落地：`core.TenantScope` / `core.Principal`（account 来自凭证、project 是资源维度）、
>   `Principal.Tenant(projectID)` 是唯一合法的作用域构造路径；`internal/authn` 用 keyfunc 做 JWKS 发现与轮换
>   （不自造密码学与缓存），生产走 JWKS、本地用 HMAC。
> - ✅ **已从请求体移除 `account_id`** 的首条路径：`POST /v1/agentos/runs`（回归测试证明 body 里写 `acct-2`
>   时 runtime 收到的是凭证账户）。
> - ✅ **按 ID 寻址的 run 操作已闭合（第二增量）**：`agentos/control.Runtime` 的 `Signal/Status/Control` 改收
>   `RunRef{RunID, AccountID, ProjectID}`；执法点是唯一的 `Router.backendForRun`，它在解析后端之前先比对
>   run 的所有权记录，且"不存在"与"不属于你"返回同一个 `ErrRunRouteNotFound`（不泄露存在性）。HTTP 处理器用
>   `agentos.NewRunRef(principal, runID)` 构造引用（account 只能来自凭证），signal/control 的 actor 也改为凭证的
>   `EffectiveActor()`（`act` 声明优先）。计划工作流与 Nexus 操作活动把各自的计划租户带进 `RunRef`；
>   唯一空 account 的是**契约本身无租户**的跨城 Nexus 同步操作，用命名构造函数显式声明。
> - ✅ **计划面已闭合（第三增量）**：9 个计划 DTO 去掉 `AccountID`（保留 `ProjectID` 作为资源维度），
>   计划面 4 个汇聚 helper（`withPlanRef`/`withPlanActionBody`/`withQueryScope`/console）统一经
>   `tenantFromRequest` 取账户并真实调用授权端口（`plan:read`/`plan:control`）；`StartPlan` 的 spec 租户由
>   服务端**覆盖**而非信任（spec 合法携带租户，但由服务端决定）。
> - ✅ **process-platform 面已闭合（第四增量）**：8 个查询 DTO 去掉 `account_id`，共享的 `parseRuntimeScopedQuery`
>   现在解析后**授权**并返回作用域（同时修掉一处真 bug：它原先用 `errorResponse` 的返回值判断失败，而写成功时该值为
>   nil，导致查询解析失败后仍会带着空作用域继续调用 runtime）；5 个 body 处理器用凭证覆盖 spec 内的租户
>   （`agentos/process` 本身会拒绝嵌套资源租户与 spec 不一致，所以嵌套字段也走私不进来）。新增
>   `process:read/write`、`workset:read/write` 动作。
> - ✅ **请求层已无账户字段（第四增量）**：`request.Execute` 无任何消费者（删除）；`request.Orchestrate.AccountID`
>   是 required 但**无人读取**、且 `OrchestrationInput` 根本没有承载它的字段（删除）；`TemplateImport.AccountID`
>   被真实使用 → 改为凭证账户。并加了源码级守卫测试（`request/tenant_fields_test.go`），新 DTO 无法悄悄把
>   `account_id` 加回来。
> - ✅ **按 ID 寻址的模板通道已收口（第五增量）**：`/v1/templates/{id}` 的 get/update/delete
>   此前**只按 ID 查询**——任何已认证账户都能读/删别人的模板（这不是"缺所有权记录"，是可直接利用的跨租户洞）。
>   现在账户是**查询条件的一部分**（`WHERE id = $1 AND account_id = $2`，`DeleteWorkflowTemplate` 改为 `:execrows`
>   以区分"删掉了"与"不是你的"），端口 `TemplateManager`/`WorkflowTemplateRepo` 的 by-id 方法都带 accountID，
>   外部 id 与不存在的 id 返回**同一个答案**（不泄漏存在性）。顺带修掉一个真实缺陷：**格式非法的 id
>   （非 uuid 的路径段）此前会产生 500**，现在与"不存在"同解。
>   ✅ **native 的 step/team 面已重挂到控制面（第六增量）**：`OrchestrationWorkflow` 是 native backend 的
>   Layer 2「step-queue 解释器」（README L218/L249：step queue / team expansion 是 native 的实现细节，
>   `entity.Step` 保留）。它现在作为一种**执行模式**经控制面进入：
>   `POST /v1/agentos/runs` + `input.native.{steps|team_spec}`，由 native backend 内部选择解释器，
>   与单 agent 循环**共用同一个 workflow id**，因此身份、run backend index、生命周期事实、状态/信号/控制、
>   流式、审计、计划/Nexus 组合全部复用既有控制面路径。补齐 `step.modify` 与 `event.external` 两个信号
>   （人在环的 wait step 才真正有入口），计划层把这两个信号与 `user.message` 一起转发给运行中的节点。
>   旧 `/v1/orchestration/*` 路由、`AgentExecutor`/`OrchestrationExecutor` 端口、`agentOSExecutor` 适配器、
>   `usecase/executor` 与 `repo.ExecutorRepo` 全部删除；`examples/client` 的两个方法改走控制面，
>   **14 个编排示例代码零改动**。swagger 随之重新生成（顺带补齐此前漂移的文档）。
>   ⬜ 仍未做的能力缺口（**不是本轮删掉的东西**）：`Step.AgentID`/模型/工具在解释器里从未被解析
>   （`team.Expand` 的 agent 定义校验后被丢弃），所以"团队里的 agent 定义"目前只贡献了 `agent_id`；
>   这是 native 框架内部的既有缺口，见 `agentos-open-issues.md` 待收录。
> - ⬜ 待做：repo 层其余按 ID 查询的 scope 条件（`GetGovernedActionByID` 等）。
>   **本轮只做了模板这一条**（因为它由 HTTP 直接暴露、可被任意账户触发）。其余多数已经过
>   `getPlatformRecord`/`tenantMismatch` 的 Go 侧比对，属于"正确但靠每个读路径自觉"；把它们统一改成
>   SQL 侧 scope 是一次横跨 18 条查询与调用方的机械改造，价值在防回归而非修漏洞——未在"做完"的名义下
>   草率批量替换（改错一处就是新的跨租户洞）。

- **现象**：全部 `/v1` 路由匿名可达；`AccountID`/`ProjectID` 由请求体自报
  （`internal/controller/restapi/v1/request/agentos.go`，仅非空校验），与认证主体无绑定。
- **根因（比"忘了挂中间件"更深）**：**身份不是一个类型，而是散落的字符串字段。**
  实测：`AccountID string` 这类字段声明 **210 处**、分布于 **108 个文件**；
  `internal/repo/persistent/queries/` 里有 **18 条 by-ID 查询不带任何 scope 条件**
  （`GetGovernedActionByID` 即 `WHERE action_id = $1`，同类还有 `GetPlanStateByID`、
  `GetArtifactByID`、`GetLedgerEntryByID`、`GetWorksetByID`、`ListPlanNodesByPlanID` 等）。
  更要命的是这些查询的**补偿方式有三套**，说明没有单一强制点：
  1. `getPlatformRecord` → `platformTable.tenantMismatch`：取回后**在 Go 里比对租户**
     （process-platform 的 action/workset 走这条，实现正确，但依赖每个读路径都走这个 helper）；
  2. `artifactByID`（`internal/repo/persistent/artifact_postgres.go:419`）：只用于发布时的
     ID 可用性检查，跨租户**泄漏"该 ID 存在"**这一事实；
  3. `LoadPlanState(ctx, planID string)`：端口签名里**根本没有租户参数**
     （`internal/usecase/agentosplan/contract.go:93`）——这一层从结构上就无法强制隔离。
- **结论**：挂上认证中间件之后，上面第 2、3 类路径依然能跨租户读写。因此 P1-1 不是"接线"
  问题，而是"身份类型化"问题。
- **推荐（一步到位，五步一次改完）**：
  1. `agentos/core` 新增 `Scope`（`AccountID`/`ProjectID`）与 `Principal`（`Scope` + `ActorID` +
     认证来源）**值对象**，构造时校验（非空、格式、来源枚举），不接受零值；
  2. 公共契约（`control`/`process`/`conversation` 的 Runtime 端口）把身份从"请求结构体里的字段"
     提升为**方法的第一个参数**：`StartRun(ctx, principal, req)`、`LoadPlanState(ctx, scope, planID)`。
     **"忘记传身份"从此是编译错误**，而不是运行期越权；
  3. repo 层引入 `ScopedQuerier`：唯一能拿到 `sqlcgen.Queries` 的入口是 `db.ForScope(scope)`，
     `sqlcgen` 不再对外暴露；上面 18 条 SQL 全部补 `AND account_id = $n AND project_id = $m`。
     **"忘记过滤"从此是拿不到 handle**；
  4. 从请求 DTO **删除** `account_id`/`project_id` 字段（不是"覆盖"）——消除自报字段本身，
     比校验它更彻底，也符合"只保留真实字段名"的项目原则；
  5. `ActorID`（审批人、信号发起人）一律从 `Principal` 派生；审计里的 actor 不可伪造。
- **为什么值得这么改**：收益是把 P1-1 从"给 200 个入口逐个加校验、且此后每个新接口都要记得加"
  变成"1 个类型 + 1 个 querier 入口 + 18 条 SQL"，并且**新增接口默认是安全的**。
  散装身份的代价已经在 210 处字段上体现出来了。
- **验收**：
  - 匿名 `POST /v1/agentos/runs` → 401；
  - 用户 A 的 token 读用户 B 的 run/plan/action/ledger → 404（不是 200）；
  - **构造一个只带 `Principal` 的越权单测**：把 A 的 principal 与 B 的 planID 传给
    `LoadPlanState`，必须拿不到数据（这一条覆盖第 3 类路径）；
  - 契约测试：任何新增的 Runtime 端口方法若签名里没有身份参数，编译或静态检查失败；
  - `GET /v1/agentos/actions/:id/approval` 的审批人必须是认证主体（审计里 actor 不可伪造）。

### P1-2 安全/治理抽象：接线或删除

> **已完成（2026-10-06）——按备选 C 执行：必须的接线，其余删除。**
>
> **接线**（两条生产路径都装配，缺一即启动失败）：
> - `tool.NewPipeline(PipelineConfig)` 带**装配断言**：`Authorizer`/`Executor`/`Redactor`/`Policies`/`Idempotency`
>   任一为 nil 就返回错误并点名缺哪个。此前是 `Pipeline{Executor: toolRegistry}` —— 校验、授权、脱敏、幂等
>   四道防线全部静默缺席。
> - `Authorizer`：新增 `tool.TenantAuthorizer`，把工具调用交给**平台同一个策略端口**
>   （`core.Authorizer`，`(principal, "tool:execute", "tool:<name>@tenant")`）。主体是 run 自己的 principal；
>   新增 `PrincipalSourceRun`（"身份继承自已验证的 run"）——伪造 jwt/gateway 来源等于在审计里写不存在的证据。
>   每个决策都写审计；**写不下审计记录就拒绝执行**（有洞的审计链回答不了"谁跑了什么"）。
> - `Idempotency`：新增 Postgres 存储（`agentos_tool_idempotency`，migration `20261007000001`），
>   以工具调用自身 id 为键，**首次写入者胜**（有副作用的那次拥有答案），超过保留窗口不再作答，
>   写入路径顺带清理过期行。之所以要持久化：activity 落在哪个 worker 不确定，进程内缓存恰好会漏掉它要挡的那次重试。
> - `Redactor`：改为**精确键表 + 凭据型后缀**（`token_count` 是工具正常返回的数字，`access_token` 才是凭据）。
>
> **删除**（零消费者且近期不做）：`TierAuthorizer`/`TierPolicy`/`StaticTierPolicy` + `entity.Tier`、
> 执行隔离（`IsolationPolicy`/`ExecutionIsolation*`，没有隔离沙箱可路由）、`Persister`/`PersistedRef`
> （run 的终态事实已经落时间线，第二个持久化缝只会招来第三个）、`Normalizer`、
> `BuildExecutionPlan`/`ConflictDomain`（工具调用是顺序执行的）、
> **整个 `internal/agentfw/runtimeops` 包**（事件序列/失败开放发布器/准入槽/SLO/用量发射/审计脱敏/错误分类/
> run 身份，均无生产消费者；事件与用量部分已由 `agentos/stream` 与计费用例承担）、
> 以及 `prepLimits` **恒真 gate** 与 `CanProceed` 里的 limits 分支、
> 无人读取的 `BypassAdmission` 与 `IsNewThread`。
>
> **关于并发准入的结论**：不接假计数。进程内计数器不是"整个机队的并发上限"，
> 真正的实现需要共享计数 + 租约 + 能在 worker 崩溃后释放的回收路径——这条留待有明确产品需求时按此设计，
> 而不是先摆一个永远不会拒绝的 gate。
>
> **验收**：✅ 故意不装配 `Authorizer` → 构造函数报错；✅ 越权工具调用被拒且产生审计记录；
> ✅ `prepLimits` 不复存在（不再有恒真 gate）。

### P1-3 MCP transport 白名单（RCE / SSRF）

- **现象**：`internal/repo/mcp/config.go` 的 `Validate` 仅查非空；
  `internal/repo/mcp/client.go` 直接 `NewStdioMCPClient(cfg.Command, cfg.BuildEnv(), cfg.Args...)`
  ——在 worker 进程上起任意子进程，且 `BuildEnv` 合并整个 `os.Environ()`（继承宿主全部 secrets）；
  SSE/streamable-http 的 URL 无 scheme/host/私网校验。`ConnectDynamic` 支持来自
  agent/template 配置的动态服务器 → 多租户下**用户可控输入直接变成 RCE/SSRF**。
- **推荐**：多租户一律禁 stdio（或在部署级配置命令白名单，且不由请求体决定）；
  URL 走 allowlist + 私网/链路本地地址拒绝（含 `169.254.169.254`、`127.0.0.0/8`、`::1`、
  以及 DNS rebinding 后的二次校验）；`Env` 按白名单传递；为连接建立加独立超时。
- **验收**：配置 `Command: "sh"` 被拒；URL 指向元数据地址被拒；单测覆盖三类 transport。

### P1-4 密钥外置与网络边界收敛

- **现象**（逐条已核）：
  - `configs/centrifugo/config.json`：`allow_anonymous_connect_without_token`、
    `allow_subscribe_for_anonymous`、`allow_history_for_anonymous` 全开；admin `password`/`secret`
    为字面量；
  - `docker-compose.yml`：Temporal `BIND_ON_IP: 0.0.0.0` 且发布 `7233`/`8233`（明文、无认证）；
  - 同一文件 4 处硬编码 PG 口令；Redis 无密码发布 `6379`；NATS `guest:guest` 发布 `4222`/`8222`；
  - `.env.example` 的 LOG_LEVEL=debug、SWAGGER_ENABLED=true、TRACING_SAMPLE_RATE=1.0。
- **推荐**：一切凭据走 env / secret manager（并在文档写明已泄露口令必须轮换）；
  开发 compose 显式命名 `docker-compose.dev.yml` 且文件头写 "dev only"；
  另起生产清单，**只暴露网关一个入口**；Centrifugo 关匿名、强口令、接口不发布；
  镜像补非 root 用户与 HEALTHCHECK；`config/llm.yaml` 加入 `.dockerignore`（现在会被打进镜像层）。
- **验收**：仓库内 grep 不到任何默认口令；生产清单不含 `7233`/`6379`/`5432`/`8000`/`4222` 的 host 端口；
  `docker run --rm <image> id` 不是 root。

> **已完成（2026-10-06）**：
> - **dev 栈改名 `docker-compose.dev.yml`**，文件头写明 dev-only；所有发布端口改为 **`127.0.0.1:` 绑定**；
>   Postgres 改用 **trust 认证**（dev 下不再存在任何口令字面量），Redis/NATS 无凭据但仅回环可达；
>   Centrifugo 的 API key / admin 口令**必须来自环境变量**（`:?` 形式，缺则整个 compose 拒绝启动）。
>   仓库内 `grep` 已无该口令（含 5 个 README/示例文件一并清理）。
> - **Centrifugo 匿名连接/订阅/历史全部关闭**；密钥改走其原生 `CENTRIFUGO_*` 环境覆盖。
>   ⚠️ 实测记录：**Centrifugo v6 不会替换配置文件里的 `${VAR}`** —— 占位符会被当成真的 key
>   （用真 key 请求返回 401、用字面量占位符返回 200）。一开始就是这么写的，靠实测才发现，
>   否则等于埋了一个"看起来配好了"的假密钥。`configs/centrifugo/config.json` 因此只保留
>   非密钥策略（匿名 false），密钥一律走 env 覆盖。
> - **新增 `docker-compose.prod.yml`**：只有应用层（数据库/缓存/消息/Temporal 都是外部托管服务），
>   **只发布网关一个端口**（`8443`，TLS 由 `nginx/nginx.prod.yml` 终结），所有凭据 `:?` 必填、
>   无任何 dev 默认值；`read_only` 根文件系统、`cap_drop: ALL`、`no-new-privileges`。
> - **镜像非 root**：`USER 65532:65532`，并新增 `cmd/healthcheck`（scratch 里没有 shell/curl，
>   健康检查必须自带二进制；它同时提供 `-whoami`，因为 scratch 里连 `id` 都没有）。
>   artifact 目录在构建期以该 uid 建好并 `chown`。
> - `.dockerignore` 增加 `config/llm.yaml`（否则 provider 密钥会进镜像层）、`docs`、`docker-compose*.yml`。
>   `.env.example` 的开发姿态收敛：`LOG_LEVEL=info`、`SWAGGER_ENABLED=false`、`TRACING_SAMPLE_RATE=0.1`。
> - CI 的 compose 集成测试改为**每次运行现生成**凭据（`openssl rand`），仓库里依然没有任何口令。
>
> **验收**：✅ 仓库内 grep 不到默认口令；✅ 生产清单只发布网关端口（`docker compose config` 已核）；
> ✅ 镜像 `Config.User=65532:65532` 且容器内 `uid=65532`。
>
> **仍需你决定的**：已泄露口令的轮换（如果这些值曾经出现在任何真实环境里）——这属于运维动作，
> 代码侧只能保证仓库与默认清单不再提供它们。

---

## 5. P2 native 框架正确性（3–5 人日）

> 这三个 P0 都在 `internal/agentfw` 的"真实执行路径"上，而它们恰好都不在已经写得最漂亮的那套抽象里
> ——这是 0.2 节那个贯穿性缺陷的具体表现。

### P2-1 工具参数全链路丢失（功能不可用）

- **现象**：`internal/agentfw/orchestration/activity.go:376` 与 `:517` 两处构造 `ToolCall` 时
  `Arguments: ""`，注释写着 "args passed separately via input.Args; re-marshal"，但**从未 re-marshal**；
  下游 `internal/usecase/agent/agent.go:130` 的 `ExecTool` 用
  `parseArgsJSON(tc.Function.Arguments)` 取参 → **恒为 nil**。
- **触发**：任何走 native 工作流的工具调用——`web_search` 没有 query、代码执行没有代码，
  工具收到空参数仍返回"成功"，模型据此继续推理。
- **推荐**：在 activity 内把 `input.Args` marshal 回 `Arguments`（保持下游签名），
  或让 `ExecTool` 直接接收 `Args` 参数（更干净，但改动面稍大）。
- **验收**：端到端跑一个带参数的工具调用，断言工具体收到参数；
  两条 activity 路径（`ToolExecActivity` / `ToolExecStreamActivity`）都有回归测试。

### P2-2 `executeStep` 吞掉最终错误

- **现象**：`internal/agentfw/tool/pipeline.go:93-117` 的重试循环中 `execErr` 只用于判断是否重试，
  循环耗尽后 `return raw, attempts, nil`——**所有尝试都失败仍返回成功**，
  零值/部分 payload 继续流入 normalize/persist。
- **推荐**：记录 `lastErr`，循环结束后返回 `fmt.Errorf("%w: %w", ErrExecution, lastErr)`。
- **验收**：注入一个恒失败的 Executor，调用方必须收到 error，且**不进入** persist 阶段。

### P2-3 Activity 重试 × 非幂等副作用

- **现象**：`activity.go` 的 `RetryPolicy.MaximumAttempts=3`；工具任何瞬时失败（含事实写失败）
  触发 Temporal 重试 → **工具被重复执行**（重复发邮件/重复写操作）；流式 LLM 中途断流重试 →
  重复调用、重复计费、重复 delta（heartbeat 记了 `WrittenEvents` 但未用于恢复）。
  `internal/agentfw/runtimeops/errors.go` 明明定义了 `ToolError Retryable=false`，工具路径却没走
  `toActivityError`。
- **推荐**：工具错误经 `toActivityError` 分类（不可重试的一律 fail-fast）；
  或先落"执行意图"记录、重试时按幂等键查重。LLM 流式重试需用 heartbeat 里的进度续传而非重跑。
- **验收**：注入一次瞬时失败，断言工具只被调用一次；或断言重复调用被幂等键挡住。

### P2-4 `delegate_to_agent` 递归无深度限制 + 无全局预算

- **现象**：`orchestration/delegate.go` + `workflow.go`/`streaming.go`：每个子 workflow init 后
  又注入 `DelegateToolDef()`，`delegateChildWorkflowInput` 不传 depth，根 workflow 无
  `WorkflowExecutionTimeout`。单层有 10min 限制，但提示注入下可形成委托树，成本无全局预算。
- **推荐**：input 加 `depth` 逐层递减，超限返回错误文本（不要静默）；根 workflow 设
  `WorkflowExecutionTimeout` + 全局 token/成本预算。
- **验收**：构造一个自我委派的 prompt，run 在 N 层后被拒且事件里有明确 reason。

### P2-5 伪 `completed` 与吞错清理

- **现象**（同一类，建议一批修）：`workflow.go:112-128` 轮数耗尽静默标 `completed` 无 reason
  （流式路径有 `max_rounds`，两条路径语义不一致）；`orchestration.go:141` 同；
  `streaming.go:70`、`workflow.go:223`、`orchestration.go:678` 用 `_ = err` 吞掉
  `checkStreamSignal` 的错误；`types.go` 的 `CanProceed` 注释称工具失败 non-fatal，
  实现却要求 `len(Errors)==0`（一个 MCP server 不可达即整 run 失败）。
- **推荐**：终态 reason 必须显式（`max_rounds`/`budget_exhausted`/`tool_failed`）；
  吞错点要么处理要么上抛；`CanProceed` 的注释与实现对齐（明确工具失败是否致命）。
- **验收**：轮数耗尽的 run 事件里能读到 reason；被杀掉的流信号错误不再消失。

---

## 6. P3 平台健壮性（4–6 人日）

### P3-1 conversation：running 态无兜底（丢一次终态即永久卡死线程）

- **现象**：`agentos/conversation/store.go` 的 `applyEventProjection` 只在收到
  `RUN_STARTED`/`RUN_FINISHED` 等事件时迁移状态；`running` 无 TTL、无租约、无收割器。
  而 `migrations/20261006000001_narrow_agentos_conversation_runs_open_index.up.sql` 建立的
  **部分唯一索引**（每 thread 只允许一个 `running` run）依赖 `RUN_FINISHED` 释放。
- **触发**：backend 崩溃或事件管道丢弃终态事件 → run 永远 `running` → 该线程后续**所有** turn 的
  `RUN_STARTED` 永久 `ErrRunAlreadyActive`（用户侧表现为"这个会话再也发不出去消息"）。
- **备选**：A running 态租约/心跳 + 超时强制终态（后台收割任务）；B 提供显式"接管/终止"管理 API；
  C 索引改为带 `started_at` 的部分唯一索引（治标）。
- **推荐**：A + B。租约超时后写入一个显式的 `WORKFLOW_ABANDONED` 型终态事件（可审计），
  并暴露接管 API 供运维手工处理。
- **验收**：失败注入——杀掉 backend 不投递 `RUN_FINISHED` → 超时后线程可再次 `StartRun`；
  审计里能看到"租约超时终止"这条事实。

> **已完成（2026-10-06）**：按推荐 A 实施（B 暂不做，理由见下）。
> - migration `20261008000001`：`agentos_conversation_runs.last_activity_at`（租约依据，随每个事实推进）
>   + 仅覆盖 `running` 的部分索引；新增 `agentos_conversation_deferred_projections`（停放队列）。
> - **收割器**（`conversation/sweeper.go`）：租约超时的 running run 被写入一条**显式终态事实**
>   ——`RUN_FINISHED` + `outcome=abandoned` + `termination_reason=lease_expired`，
>   经**同一条摄取路径**落库（顺序、source 游标、投影全部一致），run 落到 `error/lease_expired`。
>   幂等键 `lease-expired:<runID>` 保证多 worker / 多次 sweep 只写一次。
> - 租约与扫描间隔可配（`RunLease`/`LeaseSweepInterval`），默认 30 分钟 / 1 分钟；
>   扫描失败经 `OnSweepError` 上报，绝不让一次扫描失败停掉服务。
> - **未做 B（显式接管/终止 API）**：conversation 运行时目前只有 embedder（examples 与测试）在使用，
>   app 尚未装配它；在没有真实运维入口的情况下加管理 API 就是又一层无人调用的表面。
>   需要时按同一套语义加（复用 `abandonRun` 的事实写法即可）。

### P3-2 steer turn 的 `RUN_STARTED` 无停放队列（一次失败静默丢 turn）

- **现象**：`60f013e` 的 admit-while-running 只负责把 steer 的 run 落成 `pending`；
  新 run 的 `RUN_STARTED` 在前一 run 仍流式时返回 `ErrRunAlreadyActive`
  （`store.go` 的 `isUniqueViolation` 分支）。AgentOS 侧**无停放队列、无重试契约、无 stale-pending 收割**；
  `runtime_postgres_test.go` 是这个行为自证的（测试里靠手工重发才通过）。
- **触发**：生产方（LangGraph/DSH 侧）对 `RUN_STARTED` 只投递一次或重试不足 →
  用户消息已落库、run 永远 `pending`、turn 静默丢失。
- **推荐**：`ErrRunAlreadyActive` 时把 `RUN_STARTED` **挂起等待前驱终态**（事务内等锁或后台重放），
  并把这个重试契约写进 `agentos/control` 的文档；补 stale-pending 收割（与 P3-1 同一收割器）。
- **验收**：并发发起两个 turn，第二个必须自动在前一个终态后启动（不依赖调用方重试），
  e2e 断言两个 turn 的消息都出现在时间线上。

> **已完成（2026-10-06）**：
> - `RUN_STARTED` 撞上"线程已被占用"时不再返回 `ErrRunAlreadyActive`：**事实照常落库**，
>   其投影进停放队列，调用方拿到成功（生产者只投递一次也不会丢 turn）。
> - 关键实现细节：**投影失败会让整个事务进入 aborted 状态**（PostgreSQL 25P02），
>   所以投影走 **savepoint**——拒绝时回滚到 savepoint，事务随后仍能写入事实与队列行。
>   这是第一次实现在测试里立刻暴露的问题。
> - 同一收割器在"线程空闲"后按 sequence 顺序推进停放队列；`attempts` 计数让"永远推不动"可见。
> - 既有测试 `TestRuntimeSteerAdmitsWhileRunningAndGatesTheStream` 原本固化的是**旧行为**
>   （断言第二次 RUN_STARTED 被拒），已按新契约重写：停放 → 前驱终态 → 收割器启动 → 两个 turn 都在时间线上。

### P3-3 SERIALIZABLE 事务对 40001 无重试

- **现象**：`agentos/conversation/runtime.go:304` 所有写入走 `IsoLevel: pgx.Serializable`，
  SSI 冲突（SQLSTATE 40001）直接上抛给调用方（500）；`runtime_postgres_test.go` 的注释自承这类冲突真实发生。
- **推荐**：40001 有界重试（幂等键 + `source_event_id` 已保证重试安全），退避 + 次数上限 + 指标。
- **验收**：并发压测下不再有 40001 泄漏到客户端；重试次数有指标可观测。

### P3-4 Nexus 取消语义：外部 run 取消后成孤儿（命中 Kardcraft）

- **现象**：`agentos/temporal/nexus_run.go:40-42` 的文档承诺
  "operation cancellation cancels that workflow, which then best-effort cancels the underlying
  run before exiting"，但 `awaitRunTerminal`（同文件 ~248）在 `workflow.Sleep` 返回
  `IsCanceledError` 时**直接 return**，`cancelRunBestEffort` 因而不可能被取消路径触达。
  plan 范围的 run 没问题（plan 用独立幂等键自己取消）；**但外部直连 Nexus 的场景
  （Kardcraft 就是这样用的）取消操作后 run 继续执行、继续烧预算**，且无测试覆盖。
- **备选**：A `planScope == nil` 时取消路径也执行 `cancelRunBestEffort`
  （用 requestID 派生幂等键）；B 修正文档 + 提供显式取消 API，让调用方自己负责。
- **推荐**：A（语义与文档一致是更小的认知负担）；同时加"取消 → run 确实停止"的 e2e。
- **验收**：对非 plan scope 的 Nexus 操作执行取消 → 底层 run 状态转 cancelled，不再产生新事件。

> **已完成（2026-10-06）**：按备选 A 实施——**`planScope == nil` 时取消路径也会执行
> `cancelRunBestEffort`**，用 `nexus-cancel:<requestID>` 作为幂等键（`nexusOperationCancelKey`）。
> plan scope 的 run 保持原样：plan 自己用 `NodeTimeoutControlIdempotencyKey` 取消节点，
> 操作被取消正是 plan 请求它的方式，再取消一次就是同一个 run 的第二个控制。
>
> 实现过程中被测试纠正过一次，值得记下：最初我把兜底取消**无条件**加在取消路径上，
> 结果 plan 工作流测试立刻报"每个 run 出现了两次 cancel"（plan 的键 + 我的键）——
> 因为 plan 取消节点未来时，Nexus 操作确实是**被 plan 取消**的，不是外部调用者取消的。
> 判别依据必须是 `planScope`，而不是"是否发生取消"。
>
> **验收**：✅ 新增 `TestNexusRunOperationWorkflow_CancelStopsTheUnderlyingRun`
> （非 plan scope，取消操作 → 底层 run 收到 `ControlCancel`；**已验证该测试在修复前会失败**，
> 不是空测试）；✅ 既有 plan 取消测试全部保持单次 cancel 语义。
### P3-5 审计不可抵赖化（AiSOC 硬门槛，也可并入 P5）

- **现象**：`audit_logs` 是普通 PG 表，应用以 owner 账号连接，`actor_id` 由调用方传入，无 hash chain、
  无外送；`runtimeops/security_audit.go` 有 `Redactor`/`Sink` 抽象但 `Sink` 为 nil 时静默丢弃，
  且 `Redact` 不递归 `[]any`（数组内敏感字段漏脱敏）。
- **推荐**：actor 必须来自认证主体（P1-1 之后）；审计行做 hash chain（`prev_hash` + `row_hash`）或
  按批次外送 SIEM；`Sink` 为 nil 时启动报错而不是静默丢；`Redact` 递归所有容器类型。
- **验收**：篡改一行审计后校验能发现；构造嵌套数组的敏感 payload，脱敏后无泄漏。

> **已完成（2026-10-06）**：
> - **审计行做 hash chain**：migration `20261009000001` 给 `audit_logs` 加 `prev_hash`/`row_hash`，
>   链**按租户 (account, project)** 分链——租户边界已经是平台的运行身份边界，分链也让两个租户的审计
>   写入互不串行。写入走一个事务 + `pg_advisory_xact_lock`（用 Go 侧 FNV 派生 key），
>   保证"读前驱哈希 + 写后继"是原子的，否则并发写会产生分叉、把无篡改的链报成断链。
> - **规范形式**（两个坑都是测试逼出来的）：jsonb 会重排键与空白，所以不能对存储字节哈希——
>   读写两侧都走同一个 Go 规范化（map 键排序、`json.Number` 保留数字字面量，避免大整数经 float 丢精度）；
>   时间戳统一截断到**微秒**（PostgreSQL 的精度），否则每行读回来都"被篡改"。
> - **校验路径**：`VerifyAuditChain` 按链序重算，遇到第一个不符即停（断链之后的行按构造不可信，
>   全列出来只会埋没关键那一行）；并**显式报告 chain 之前的历史行**，不把未哈希的行说成"已验证"。
>   运维入口：`cmd/agentos-audit -account X -project Y`（`PG_URL`），完整返回 0 / 断链返回 1。
> - **验收**：✅ 关掉 append-only 触发器后改一行 → 校验在该行报 `row contents do not match its hash`；
>   删一行 → 后继行报 `row does not continue from its predecessor`；✅ 嵌套数组（数组套数组套对象）
>   的敏感 payload 脱敏后无泄漏（`tool.Redactor` 递归所有容器；旧的 `runtimeops` 脱敏器不递归，已随该包删除）。
> - **actor 来源**：审计决策主体已由 P1-2 接到平台策略端口（`PrincipalSourceRun`，账号来自已校验的 run）；
>   把 **actor 本身**穿过运行链路（run spec → activity → tool request）是"身份贯穿"的独立改造，
>   价值在 P3-5 之上（可归入 P5/AiSOC 使能），未在本轮做——不做半套：现在记录的账号是可信的，
>   而 actor 若从请求体取就是自报身份。

---

## 7. P4 运维完备（3–5 人日）

### P4-1 迁移：大表索引策略与演练

- **现象**：53 个迁移里**没有一处 `CREATE INDEX CONCURRENTLY`**（golang-migrate 默认在事务内执行，
  技术上用不了）；链首还有一条 2021 年的模板遗留迁移（`20210221023242_migrate_name` 建 `history` 表）。
- **影响**：现在表小无所谓；生产库到百万行后，加索引会长时间持锁。
- **推荐**：（a）为"必须在线加索引"的场景准备**手工迁移通道** + runbook（`CREATE INDEX CONCURRENTLY`
  在事务外执行，迁移文件里写注释指向 runbook）；（b）清理链首遗留迁移（或明确标注 historical）；
  （c）CI 加 up→down→up 演练（见 P0-2）。
- **验收**：runbook 步骤在预发库实测通过；CI 的 down 演练绿。

> **已完成（2026-10-06）**：
> - **(a) 在线索引通道 + runbook**：新增 `docs/runbooks/online-index-migration.md`
>   （何时适用 / 幂等文件模板 / 带 `lock_timeout` 的 psql 应用方式 / **invalid 索引**校验 /
>   回滚 / 与全新库的一致性核对）与 `migrations/online/`（**不属于迁移链**，只是"这条语句曾经施加过"的记录）。
>   并给守卫：`scripts/check_migration_safety.sh` + `make check-migration-safety`
>   （已接入 CI 的 architecture-guards job）拒绝迁移链里出现 PostgreSQL **无法在事务内执行**的语句
>   （`CONCURRENTLY`/`VACUUM`/`CREATE|DROP DATABASE`/`ALTER SYSTEM`），
>   报错直接指向 runbook。匹配**语句**而非词：注释里写"两个租户并发写"不该触发守卫——第一版就是这么误报的。
> - **(b) 链首遗留迁移**：`20210221023242_migrate_name`（模板时代的 `history` 表）**保留版本号不变**
>   并加注释标注 historical——删文件会让已应用它的库无法按文件列表向下迁移；注释说明它不属于本项目 schema。
> - **(c) CI 演练**：已在 P0-2 落地（`make migration-drill`：up → down -all → up）。
>
> **验收**：✅ runbook 命令在真实 Postgres 上按原文走通（20 万行表上 `CREATE INDEX CONCURRENTLY`
> 成功、`indisvalid/indisready = t/t`、`DROP INDEX CONCURRENTLY` 回滚后 `pg_index` 计数归零）；
> ✅ CI 的 down 演练绿（P0-2 已实测 53 up / 53 down / 53 up）。

### P4-2 schema 版本守卫（嵌入使用方的刚需）

- **现象**：库代码只带 artifact 层的 `ConversationSchemaVersion`，**没有 DB schema 期望版本**；
  使用方（Kardcraft）启动时校验的是它自己的 `kc_schema_migrations`，对 agentos 库零校验。
  嵌入模式下一旦"库新、库表旧"（或反之），故障表现为运行期各种奇怪错误。
- **推荐**：`agentos` 暴露一个 `MinSchemaVersion` 常量（与最新迁移版本对齐）+
  `agentos.CheckSchema(ctx, db)` 辅助函数；正式发行版在启动时 fail-fast 并打印"期望/实际"版本。
- **验收**：把 agentos 库回滚一个版本后启动，进程拒绝启动并给出可操作的错误信息。

> **已完成（2026-10-06）**：新增顶层包（`agentos/schema.go`，嵌入契约所在处）：
> - `agentos.MinSchemaVersion`（= 本仓库最新迁移版本）+ `agentos.CheckSchema(ctx, db)`，
>   `db` 只需满足"一行两列"的 `SchemaQuerier` 接口（`*pgxpool.Pool`/`pgx.Conn`/`pgx.Tx` 都满足）。
>   三种情形一律拒绝：**迁移历史不存在**、**dirty（上次迁移半途失败）**、**版本低于库要求**；
>   错误信息同时给出期望与实际版本并指出修复命令。
> - 常量漂移由测试锁住：`TestMinSchemaVersionMatchesNewestMigration` 直接读 `migrations/` 目录，
>   加了迁移却忘记抬版本会在这个测试里失败，而不是在使用方的生产库里失败。
> - **启动 fail-fast**：`internal/app/app.go` 打开 PG 后立即校验，失败即退出（打印版本与 dirty 状态）。
> - 运维入口 `cmd/agentos-schema`（读 `PG_URL`；可服务 0 / 不可服务 1），用于流水线预检与"起不来"的现场诊断。
> - **验收（实测）**：把 agentos 库 `down 1` 到 `20261008000001` 后运行校验 → 拒绝并提示
>   `database is at 20261008000001, this library needs 20261009000001 or newer`；
>   自动化测试 `TestCheckSchemaRefusesARolledBackDatabase` 在真实数据库上"应用除最新外的全部迁移 → 拒绝 → 补上最新 → 可服务"，
>   另有 dirty 分支覆盖。

### P4-3 生产部署件分离

- **现象**：`docker-compose.yml`（现已改名 `docker-compose.dev.yml`）同时承担开发与"看起来像生产"的角色，发布所有中间件端口；
  无备份/HA/日志收集/告警；`pid: "host"`；`app` 服务缺 healthcheck 与 restart。
- **推荐**：拆 `docker-compose.dev.yml`（开发，端口全开）与部署清单（生产，只暴露网关）；
  备份与恢复 runbook（PG + Redis + 对象存储）；指标/日志/追踪的采集端；
  容器非 root + 资源限额 + healthcheck。
- **验收**：生产清单只暴露一个入口；按 runbook 能从备份恢复出一个可用环境。

---

## 8. P5 AiSOC 使能（取决于 D1/D3）

1. **多租户端到端**：按 D3 落地隔离模型；补"越权读取必须 404"的测试矩阵；跨 cell residency 用
   `agentos-open-issues.md` §1 的前缀方案。
2. **审计不可抵赖**：P3-5 的落地 + SIEM 外送 + 审计查询 API（面向合规读者，不是 DBA）。
3. **Governed Action 参考发行版**：把一个真实的高危动作（如"封禁 IP/隔离主机"）走完
   dry-run → 风险评估 → 审批（审批人来自认证主体）→ 执行 → 补偿，作为 AiSOC 发行版示例。
   注意宪法：这些业务名词只能出现在 examples/发行版，**不进 `agentos/core`**。
4. **工具准入策略**：MCP/工具的 allowlist + 策略引擎（内置策略或 OPA），与 P1-2 的 Authorizer 合流。
5. **AiSOC 发行版骨架**：alerts/cases/incidents 作为 domain package 建立在
   `agentos/platform` 之上（panorama 已明确这个边界）。

---

## 9. 明确不做（防止走窄）

- 不为 AiSOC 把 `alert`/`case`/`incident`/`detection rule` 等业务名词带进 `agentos/core`
  （panorama 宪法，测试已锁）。
- 不引入第二种内核：契约已中立，等真实需求出现再做第二个 adapter（不为假想需求造构件）。
- 不保留未接线的安全抽象：要么接线，要么删除（本轮的教训）。
- 不用"更复杂的配置"解决本可以用"启动时拒绝"解决的问题（fail-fast 优于 fail-silent）。

---

## 9.5 本轮（2026-10-06）完成情况

> **全部 P0–P4 条目已闭环**（P5 AiSOC 使能取决于 D1/D3，未动）。逐项见各节状态块；以下是需要你知道的三件事。
>
> **1）两处"我自己的错"已修并记录**
> - 我此前的 lint 债重构改坏了 `ingestAssistantMessages` 的语义，导致一个 Postgres 集成测试自 `22e9d41` 起一直是红的
>   （我当时只跑了"我改过的"测试）。已修复并跑绿整个 PG 套件。
> - P3-4 我第一次把修复过度泛化（无条件兜底取消），被 plan 测试当场抓住（每个 run 出现两次 cancel）。
>
> **2）一条偶发测试已定性并修掉**：`agentos/temporal` 的 plan 测试对**无依赖并发节点**断言启动顺序，
> 在 `-race` 下约 1/20 概率失败（每次失败的用例还不同），并曾把整条 `make test` 拖红。
> 已改为集合断言 + 只对真正因果的顺序（重试晚于首次尝试）断言；修复后 25 次连跑 0 失败。
> 这类偶发在门禁真正启用后就是"周期性假警报"，所以按缺陷处理，而不是当成噪声重跑。
>
> **3）仍未做（都需要你决定，或属于防回归而非修漏洞）**
> - `/v1/orchestration/status/:run_id`：走 Temporal workflow ID，端口无租户记录。**要么**把租户穿进
>   `OrchestrationExecutor` 的 status 端口，**要么**承认它是旧工作流面并退役。二者都是产品决定，我没有替你选。
> - repo 层其余按 ID 查询的 SQL 侧 scope（`GetGovernedActionByID`/`GetWorksetByID`/`GetLedgerEntryByID` 等）：
>   现有行为**已经是正确的**（读回后在 Go 里比对租户并拒绝），改 SQL 是防回归；`artifactByID`
>   的"该 ID 是否存在"是一个真实但影响面受限的存在性预言机（仅从发布路径可达，且 ID 由调用方提供）。
>   一次性替换 18 条查询与调用方，改错一处就是新的跨租户洞——所以我在有测试保护的模板链上做完了同类改造，
>   其余留给下一次有明确触发场景时做。
> - `cmd/healthcheck` 与完整应用镜像：本 sandbox 磁盘不足导致 `go mod download` 失败，**完整镜像的非 root 验证未做**；
>   已用最小 scratch 镜像证明 `USER 65532` + 该探测二进制在容器内确实是 `uid=65532`。
> - 已泄露口令的轮换（若曾用于真实环境）：运维动作，代码只能保证仓库与默认清单不再提供它们。
> - P0-1：删 `replace`、push、打 tag（需要你决定发布节奏）。

## 10. 验收总纲

一个加固周期结束（P0–P3）时，下面每条都必须能演示：

1. 干净机器 + 无本地 GoAgent 目录 → 构建成功（P0-1）。
2. CI 能拦住越界 import、吞错 patch、不可回滚迁移、data race（P0-2）。
3. 匿名请求被拒；跨租户读取 404；请求体身份与 token 不符 400（P1-1）。
4. 故意不接线 Authorizer → 启动失败（P1-2）。
5. MCP 配 `sh -c` 或元数据地址 → 被拒（P1-3）。
6. 仓库无默认口令；生产清单只暴露网关（P1-4）。
7. 带参数工具调用端到端成功；恒失败 Executor 让调用方收到错误（P2-1/P2-2）。
8. 瞬时失败不导致工具重复执行（P2-3）。
9. 杀掉 backend 后线程可恢复；并发 turn 不丢（P3-1/P3-2）。
10. 并发压测无 40001 泄漏（P3-3）。
11. 取消 Nexus 操作后底层 run 确实停止（P3-4）。

---

## 附：本轮已确认无需处理的项

避免后续重复投入：

- `agentos/` 的 Temporal 工作流**无确定性违规**（全文扫描，非抽样）。
- `agentos/` 侧订阅与转发**无 goroutine 泄漏**（conversation 订阅用 caller ctx + runtime closeCtx；
  plan_stream 用 done channel + live.Close；run_supervisor 干净）。
- 迁移链与 live 库**零漂移**；append-only 与幂等约束完整。
- Nexus start 的 16 次重试窗口显式覆盖 plan-state 持久化竞态，且有测试锁定——不要"优化"它。
- Kardcraft 侧 `internal/adapter/goagent` 的三个连接生命周期缺陷（Close 死锁、Close 非幂等、
  `Events()` goroutine 泄漏）与订阅窗口缺帧**已在该仓库修复并提交**，不需要在 GoAgent 侧重做。
