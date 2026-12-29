# GoAgent

> **GoAgent** — open-source **долговременный control plane для длительных агентных нагрузок** на базе Temporal и PostgreSQL. Подключайте свой runtime агента — запускайте run'ы, закрывайте опасные действия ручным согласованием, переживайте `kill -9` и отслеживайте исполнение через один API.

[![Web Framework](https://img.shields.io/badge/Fiber-Web%20Framework-blue)](https://github.com/gofiber/fiber)
[![Workflow Engine](https://img.shields.io/badge/Temporal-Workflow%20Engine-blue)](https://temporal.io/)
[![Event Backbone](https://img.shields.io/badge/NATS%20JetStream-Event%20Backbone-blue)](https://nats.io/)
[![SQL Compiler](https://img.shields.io/badge/sqlc-Type--Safe%20SQL-blue)](https://sqlc.dev/)
[![Database Migrations](https://img.shields.io/badge/golang--migrate-Schema%20Updates-blue)](https://github.com/golang-migrate/migrate)
[![Logging](https://img.shields.io/badge/ZeroLog-Structured%20Logging-blue)](https://github.com/rs/zerolog)
[![Metrics](https://img.shields.io/badge/Prometheus-Metrics%20Integration-blue)](https://github.com/ansrivas/fiberprometheus)

## Что вы получаете

- 🛡 **Долговременные run и plan** — трёхдневный диалог переживает сбои, деплои и многосуточные ожидания; жизненный цикл живёт в workflow, а не в памяти.
- 🔌 **Любой агентный бэкенд** — LangGraph, Claude Agent SDK, OpenAI Agents SDK, DeepSeek Harness (DSH) или любой HTTP/gRPC/Temporal-сервис за одним контрактом ([`external-backend-contract.md`](docs/architecture/external-backend-contract.md)).
- 🚦 **Управляемые действия** — опасная работа проходит dry-run, оценку рисков, согласование, исполнение и компенсацию, прежде чем коснуться реального.
- 🧾 **Аудит, который выдерживает проверку** — решения, улики, акторы и обоснования попадают в ledger с хеш-цепочкой, защищённой от подмены.
- 📺 **Встроенный стриминг** — живой прогресс по SSE; крупные полезные нагрузки живут в claim-check-хранилищах и не раздувают историю workflow.
- 💳 **LLM/MCP-хаб Bifrost и неизменяемые факты использования** — маршрутизация моделей, прайсы и MCP-проксирование вынесены в отдельный [Bifrost](docs/architecture/bifrost-llm-hub.md), а GoAgent фиксирует защищённые от подмены `usage_facts` и ставит шлюзы согласования на опасные MCP-инструменты ([`mcp-hub.md`](docs/architecture/mcp-hub.md)).
- 🧩 **Опциональные платформенные хабы из коробки** — ReBAC-авторизация на [OpenFGA](docs/architecture/openfga-authz.md), 4-уровневый [Skill Hub](docs/architecture/skill-hub.md) с CoW-синхронизацией к следующему ходу и подписанными/шифрованными пакетами `.agpkg`, а также [IM Center](docs/architecture/im-center.md) без лишнего AI (`Koishi + Satori` / `octop-gateway`) с привязками групп/ЛС и карточками согласования.
- 🏢 **Мультитенантность сквозная** — изоляция account/project принудительно держится вплоть до fail-closed политик Row-Level Security (RLS).

## Быстрый старт

Нужны Go 1.26+, Docker и Docker Compose.

### 1. Запустить 5-минутное демо восстановления после сбоя и согласования (только Postgres + Temporal)

Не требуются API-ключ, Redis, Centrifugo или NATS. Одна команда поднимает минимальный стек Postgres + Temporal + внешний Python демо-агент на изолированных портах, запускает GoAgent, отправляет долговременный Run и опасный Governed Action, **убивает GoAgent через `kill -9` посреди работы**, поднимает новый процесс, доказывает, что те же `run_id` и ожидающее согласование сохранились, одобряет действие и доводит задачу до конца:

```sh
make quickstart-demo
```

Подтверждённый вывод ([`examples/quickstart-crash-recovery`](examples/quickstart-crash-recovery/)):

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

### 2. Подключите собственного внешнего агента (Python AI SOC демо, без встроенного LLM)

Запустите GoAgent в режиме чистого control plane для управления внешним Python HTTP-агентом ([`examples/http-backend/python-soc-agent`](examples/http-backend/python-soc-agent/)) — только Postgres + Temporal, без Redis / Centrifugo / NATS и без конфигурации встроенного LLM:

```sh
make byo-agent-demo
```

### 3. Полный локальный стек разработки

Redis, Centrifugo и NATS JetStream опциональны для одноузловой разработки (оставьте их URL пустыми для внутрипроцессных реализаций по умолчанию). Чтобы поднять полный многопроцессный стек:

```sh
# Один раз: сгенерировать dev-учётные данные (.env). Без них стек
# откажется стартовать, и репозиторий их не поставляет.
make dev-secrets

# Поднять полные зависимости: Postgres, Redis, NATS JetStream, Centrifugo, Temporal
make compose-up

# Запустить приложение (сборка с тегом migrate и применением миграций)
make run
```

- REST API: `http://127.0.0.1:8080` — [`/healthz`](http://127.0.0.1:8080/healthz), [`/metrics`](http://127.0.0.1:8080/metrics), [`/swagger`](http://127.0.0.1:8080/swagger)
- Опциональные платформенные хабы: `make compose-up-gateway` (Bifrost LLM + MCP Hub `:8088`), `make compose-up-authz` (OpenFGA `:8085`), `make compose-up-im` (Koishi + Satori IM Console `:5140`)
- Основной стек в Docker (с автомиграциями): `make compose-up-all`
- Всё одной командой (app + миграции + Bifrost + OpenFGA + Koishi IM): `make compose-up-full`
- Интеграционные тесты (внутри контейнерной сети): `make compose-up-integration-test`

## Проблема

Это всегда случается одинаково, около трёх ночи: модель вызвала ваш платёжный инструмент, pod перезапустился посреди run, а в канале спрашивают, что агент на самом деле сделал с данными, — и никто не может этого доказать.

Модель — один из слоёв продукта, а не сам продукт. Апгрейды модели бесплатно усиливают этот слой — и никак не затрагивают всё вокруг него. Продукт, чей ключевой цикл включает долгую AI-работу, всё равно обязан инженерно ответить: что происходит, когда процесс умирает посреди run, как трёхдневный диалог переживает рестарты, кто одобрил тот вызов инструмента, что именно агент сделал с моими данными и сколько это стоило.

Каждая AI-команда вручную собирает одну и ту же неблестящую машинерию ради этих ответов — жизненный цикл run, устойчивые к сбоям очереди задач, диспетчеризацию инструментов, стриминг прогресса, хранилище артефактов, аудит, учёт использования. Эта машинерия ничего не знает о продукте: студия флеш-карточек и платформа security-ops нуждаются в *одной и той же* половине — различаются только их существительные.

Пять проблем распределённых систем, каждая усилена недетерминированными рассуждениями:

| Проблема продакшена | Что добавляют агенты | Что обязана взять на себя система |
|---|---|---|
| Долгая работа | диалоги, согласования и циклы наблюдения длятся днями | долговременные ожидания, таймеры, восстановление после сбоев |
| Внешние побочные эффекты | модель *точно* вызовет ваши платёжные и нотификационные инструменты | идемпотентность, повторы, компенсации, шлюзы согласований |
| Недетерминированные решения | одна цель — множество путей рассуждения | шлюзы политик, бюджеты, зафиксированные обоснования |
| Много участников | команды, агенты и люди одновременно | контракты, изоляция, авторизация |
| Постоянные изменения | дрейфуют промпты, схемы инструментов и политики | версионируемые схемы, управляемые миграции |

GoAgent — эта машинерия, превращённая в продукт. LLM отвечает за неопределённые когнитивные шаги; долговременный workflow — за определённый вокруг них жизненный цикл и governance.

## Что такое GoAgent

```mermaid
graph TB
    subgraph PRODUCTS["Ваши продукты — любой домен"]
        direction LR
        P1["студия флеш-карточек<br/>(крафт в диалоге)"]
        P2["платформа security-ops"]
        P3["dev-инструмент · игра · что угодно<br/>с долгой AI-работой"]
    end

    subgraph AGENTOS["GoAgent / AgentOS"]
        CP["Agent Control Plane<br/>runs · plans · signals · capabilities"]
        PP["Durable Process Platform<br/>resources · ledger · governed actions · worksets"]
        NX["Nexus API<br/>долговременные межсервисные операции"]
    end

    subgraph STATE["Долговременность и факты"]
        T["Temporal<br/>состояние · таймеры · повторы · восстановление"]
        N["NATS JetStream<br/>транзакционный outbox → проекции · зеркала"]
        P[("Postgres<br/>ledger · хешированная аудит-цепочка · проекции")]
    end

    subgraph BACKENDS["Агентные бэкенды"]
        LG["LangGraph · ADK · OpenAI<br/>агентные runtime"]
        DSH["DeepSeek Harness (DSH)<br/>coding-агентные harness'и"]
        EXT["Любой HTTP · gRPC ·<br/>внешний Temporal-сервис"]
    end

    PRODUCTS -->|"нейтральные к движку контракты<br/>agentos/core · control · process"| AGENTOS
    CP --> BACKENDS
    PP --> STATE
    NX --> T
```

Три решения несут всю конструкцию:

- **Ваши существительные остаются вашими.** Доменная работа приходит как обобщённые `ResourceRef` — набор карточек и кейс безопасности для AgentOS одна и та же сущность. Он никогда не учит вашу доменную модель, а ваш продукт никогда не трогает его внутренности: публичные контракты (`agentos/core`, `agentos/control`, `agentos/process`) не импортируют ни один движок исполнения, что зафиксировано `make check-import-boundary`.
- **Control plane владеет оркестрацией; бэкенды — исполнением.** GoAgent запускает, сигнализирует, контролирует и наблюдает run'ы, *принадлежащие бэкендам*, и компонует их в долговременные планы между бэкендами. Бэкенд — это сервис LangGraph или ADK, runtime DeepSeek Harness (DSH) или любой HTTP/gRPC/Temporal-сервис; граф, шаги и инструменты внутри остаются там.
- **Крупные полезные нагрузки не попадают в историю workflow.** Промпты, ввод-вывод инструментов и улики лежат во внешних хранилищах и входят по claim-check; workflow хранит состояние, команды и ссылки. Зафиксированные факты идут из транзакционного outbox в JetStream к проекциям, зеркалам и аналитике; REST, MCP и консоли читают read-модели Postgres, но никогда высокочастотные workflow-запросы.

## Жизнь одного события

Data plane — это факты, текущие в одну сторону. Проследим один зафиксированный факт:

1. **Исполняется run.** Внешний бэкенд — LangGraph, DSH или любой HTTP/gRPC/Temporal-сервис — делает когнитивную работу. Крупные полезные нагрузки (промпты, ввод-вывод инструментов, улики) уходят по claim-check во внешние хранилища; история workflow хранит состояние, команды и ссылки.
2. **Факт коммитится вместе со своим состоянием.** Домен пишет событие и описываемое им состояние в *одну* транзакцию Postgres, в транзакционный outbox. Сбой между коммитом и публикацией ничего не теряет: факт уже долговременен.
3. **Единственный drainer публикует его.** Один издатель на деплой превращает записи outbox в записи JetStream — версионируемый конверт со стабильным event id (повторы дедуплицируются по нему), entity ref (шард упорядочивания) и принадлежностью тенанту.
4. **Проекции потребляют его обратно.** Долговременный consumer проигрывает лог в read-модели Postgres. Таймлайн run восстанавливается из одного лишь лога; перестроенная таблица лечится повтором, а не повторной публикацией.
5. **Читатели никогда не трогают workflow.** REST, MCP и консоли читают read-модели Postgres; живые дельты UI идут отдельно по SSE/Centrifugo и никогда не попадают в streams.

Точка расширения вытекает из самой формы: аналитический движок — это просто consumer №2. Когда агрегация между run перерастает Postgres — учёт стоимости по миллионам run, аудиторская форензика, метрики eval — ClickHouse-sink подписывается на тот же лог под своим долговременным именем и бэкфиллится с самой старой сохранённой записи. Продюсеры никогда не узнают о его существовании. Единственное решение, которое стоит принять рано, — retention лога: лимиты стрима — это контракт, по которому проигрывает каждый потребитель, настоящий и будущий.

Backbone опционален в каждом деплое — пустой URL, и сервис работает без лога фактов; домены, ставящие записи в outbox, не замечают разницы.

## На практике

[Kardcraft](https://github.com/TekkenSteve/Kardcraft) — диалоговый продукт крафта флеш-карточек для интервального повторения — работает на этом дизайне: его графы производства карточек на LangGraph являются бэкендом AgentOS, а его Go-оркестратор задач — нижестоящим потребителем `agentos.PlanRuntime`. Вот мера чистоты границы: адаптер AgentOS в оркестраторе, по его собственному контракту, — *единственный пакет Kardcraft, который знает типы AgentOS*.

## Гарантии

Чек-лист, по которому платформенный ревьюер реально проходит проект:

- **Долговременность** — run'ы и plan'ы переживают сбои, деплои и многосуточные ожидания; `run.status` через Nexus — снапшот с ограниченным устареванием (≈5 c), никогда не блокирующий вызов бэкенда.
- **Независимость от бэкенда** — LangGraph, ADK, DeepSeek Harness (DSH), HTTP, gRPC и внешний Temporal стоят за одним контрактом; элементы батчей ограничены лимитами capability и не раздуваются в тысячи plan-узлов.
- **Управляемость** — опасная работа идёт через dry-run, оценку рисков, согласование, исполнение, отмену и компенсацию (`GovernedActionRuntime`) с неизменяемой привязкой параметров вызова и атомарными переходами; идемпотентность внешних эффектов по-прежнему зависит от целевой системы.
- **Аудируемость** — решения, ссылки на улики, акторы и обоснования попадают в ledger; журнал аудита выстроен в хеш-цепочку и защищён от подмены.
- **Учёт и биллинг** — неизменяемые `usage_facts` записываются через `/v1/agentos/usage-facts`, а маршрутизация LLM-провайдеров, прайсы и биллинг делегированы [Bifrost](docs/architecture/bifrost-llm-hub.md) или финансовой системе хост-продукта.
- **Мультитенантность** — изоляция account/project сквозная, включая строковые ключи тенантов в схеме.
- **Нейтральность к движку** — публичные контракты не содержат Temporal-импортов; Temporal целиком живёт в адаптере `agentos/temporal` и может быть заменён, не трогая ни одного потребителя.
- **Край интероперабельности** — `cmd/agentos-plan` валидирует plan'ы, выдаёт JSON Schema для авторинга и импортирует/экспортирует [Serverless Workflow](https://serverlessworkflow.io/) как формат обмена.

## Место в экосистеме

Каждый слой агентного стека сейчас на волне. Они решают разные задачи:

| Класс | Примеры | Единица сервиса | Что оптимизируют |
|---|---|---|---|
| Агенты-компаньоны | OpenClaw (🦞), Hermes, Muse, Cue, Grokbot | внимание одного человека | личность, личный контекст, чат-каналы |
| Продукты автономных задач | Manus | один результат задачи | сквозное исполнение в песочнице вендора |
| Coding-агентные harness'и | DeepSeek Harness, Claude Code, Codex | сессия одного разработчика | цикл агента: инструменты, песочница, ревью |
| Агентные фреймворки | LangGraph, CrewAI | код вашего приложения | построить одно агентное приложение |
| **GoAgent (AgentOS)** | **этот репозиторий** | **агентная нагрузка одного продукта** | долговременность, governance, аудит, биллинг, мультитенантность — как платформа, которой владеет продукт |

**GoAgent — это harness?** Нет. Harness — это кабина *одного* агентного цикла: он ведёт инструменты, песочницу и ревью для одного разработчика в терминале. GoAgent — диспетчерская служба для *множества* run'ов, принадлежащих бэкендам: жизненный цикл, governance и аудит всей нагрузки. Они сочетаются, а не конкурируют: агент, собранный в harness'е (или любой HTTP/gRPC/Temporal-сервис), подключается как один из бэкендов под control plane — именно так в него уже встроены LangGraph и OpenCode-подобные runtime. И GoAgent — не фреймворк, против которого вы пишете код в своём процессе; это инфраструктура, которую ваш продукт *использует — через REST, встраивание в Go или чисто типовые контракты.

## Обзор API

REST версионируется под `/v1`; полный справочник — на [`/swagger`](http://127.0.0.1:8080/swagger). Форма такая:

| Область | Представительные эндпоинты |
|---|---|
| Run'ы | `POST /v1/agentos/runs` · `GET /runs/{id}/status` · `GET /runs/{id}/attempts` · `POST /runs/{id}/control` · `GET /runs/{id}/commands` |
| Долговременные plan'ы | `POST /v1/agentos/plans` · `GET /plans/{id}/status` · `GET /plans/{id}/events` (SSE) · `GET /plans/{id}/audits` · `GET /plans/{id}/artifacts/{id}` |
| Инструменты авторинга | `GET /v1/agentos/plans/schemas/{kind}` · `GET /v1/agentos/plans/author` · `cmd/agentos-plan` (validate / schema / импорт-экспорт Serverless Workflow) |
| Учёт и MCP Hub | `POST/GET /v1/agentos/usage-facts` · `POST/GET/DELETE /v1/agentos/mcp/profiles` · `POST /v1/agentos/mcp/profiles/{id}/evaluate` |
| Skill Hub и `.agpkg` | `POST /v1/agentos/catalog/skills/releases` · `POST /import` · `PUT /bindings` · `POST /bindings/{id}/rollback` · `GET /manifest` (ETag 304) · `GET /blobs/{sha256}` |
| IM Center | `POST/GET /v1/agentos/channels/instances` · `PUT/GET/DELETE /bindings` · `POST /inbound` · `POST /approvals/callback` · `GET /audits` |

## Структура проекта

Небольшая публичная граница **AgentOS** плюс адаптеры и оболочка приложения. Пакеты реализаций в `internal/` не являются публичными контрактами.

```text
Публичные порты (нейтральны к движку, без Temporal-импортов)
  agentos/core          # signals, controls, events, artifacts, tools, errors
  agentos/control       # контракты run и plan, capabilities, backend refs
  agentos/process       # resources, ledger, governed actions, batches, projections
  agentos/platform      # фасад композиции, когда приложению нужны оба плана
  agentos/conversation  # threads → runs → messages: встраиваемая библиотека сессий
  agentos/stream        # контракты потокового data-plane

Адаптер по умолчанию
  agentos/temporal   # Temporal + Postgres + Redis + artifact store
  agentos/nexusapi   # версионируемый контракт Nexus-сервиса

Оболочка приложения (не публична)
  internal/controller   # REST-транспорт
  internal/usecase      # сценарии приложения (включая mcp, skill, channel, eventing, billing)
  internal/repo         # только персистентность (sqlc-first Postgres, memory, outbox)
  internal/adapter      # исходящие адаптеры (бэкенды http/grpc/dsh/temporal, blob-артефакты, шины потоков)
  internal/authz        # авторизаторы tenant и OpenFGA ReBAC
  internal/temporal     # инициализация клиента и воркеров Temporal
  internal/app, cmd/    # связывание и точки входа (включая agentos-migrate, agentos-plan, agentos-pack)
  pkg/agpkg, skillsync  # переиспользуемый кодек .agpkg v1 и библиотека 3-уровневой CoW-синхронизации навыков
```

Два правила сохраняют границу честной: `agentos/control` никогда не импортирует `agentos/process` (агентные run'ы не знают бизнес-семантики), а `agentos/process` никогда не импортирует `agentos/control` (долговременные процессы существуют и без исполнения агентов). SQL живёт в `internal/repo/persistent/queries/*.sql` и компилируется `make sqlc` в типобезопасные связки — без ORM и без сборки SQL в рантайме.

## Режимы использования

1. **Автономный сервер** — запустите GoAgent как сервис; ваш продукт работает с ним через REST control plane.
2. **Встраивание как Go-библиотеки** — импортируйте границу AgentOS и поднимите её адаптером по умолчанию:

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

3. **Только публичные типы** — импортируйте `agentos/core` и `agentos/control` для общих контрактов.

Для каждого режима есть запускаемые примеры в [`examples/`](examples/) (REST, embed, types).

## Разработка

```sh
make sqlc                # перегенерировать типобезопасные SQL-связки (обязательно после правок query/schema)
make swag-v1             # перегенерировать Swagger-документацию
make mock                # перегенерировать gomock-моки
make test                # юнит-тесты (-race)
make compose-up-integration-test   # интеграционный набор внутри контейнерной сети
make linter-golangci     # линтер
make check-import-boundary        # нейтральность публичных контрактов к движку
make check-workflow-determinism   # детерминизм Temporal workflow
```

Конфигурация по 12-factor, только переменные окружения — см. [config/config.go](config/config.go) и [.env.example](.env.example). Миграции организованы в семь независимых встроенных модулей без внешних ключей и привязки к схеме `public` в [`migrations/`](migrations/) (`control`, `governance`, `conversation`, `metering`, `catalog`, `channel`, `rls`), каждый со своей таблицей версий `schema_migrations_<module>`, поэтому хост-приложение может устанавливать только нужные модули (`AGENTOS_MIGRATION_MODULES` / `cmd/agentos-migrate`). Трейсинг — OpenTelemetry (`TRACING_ENABLED`), метрики — Prometheus, логи — zerolog. Архитектурные правила, стандарты кода и чек-лист PR описаны в [CONTRIBUTING.md](CONTRIBUTING.md), а актуальный план рефакторинга и документация хабов P3 — в [docs/architecture/refactor-roadmap.md](docs/architecture/refactor-roadmap.md).

## Перспективы

- **Ядро — всего лишь деталь.** Публичные контракты не называют движок исполнения; Temporal живёт в одном адаптере. Другое долговременное ядро можно подставить, не трогая ни одного потребителя.
- **Обещания вместо опросов.** Поверхность Nexus растёт к долговременным межсервисным операциям, которые держатся сквозь сбои секунды и дни за счёт явной идемпотентности и сверки, вместо самодельных опросов статуса.
- **Факты текут в одну сторону.** Транзакционный outbox → хребет JetStream становится каноничным источником фактов: проекции, зеркала, аналитика и реплей подписываются; UI-дельты идут отдельно через Centrifugo и в стримы не попадают.
- **MCP как лингва франка инструментов.** Внешние MCP-шлюзы ([Bifrost / ContextForge](docs/architecture/mcp-hub.md)) сочетаются с тенантными MCP-профилями и шлюзами согласования GoAgent; каталоги capability и artifact-schema — версионируемые JSON Schema: то, что нужно агентному маркетплейсу раньше, чем сами агенты.
- **Агенты как коммунальная услуга.** Финал — агентная работа, которой пользуются как электричеством: тарификация через ledger, защита от подмены через аудит-цепочку, ограждение через governed actions — скучные ровно настолько, насколько положено инфраструктуре.

## Ссылки

- [Temporal](https://temporal.io/) · [NATS JetStream](https://nats.io/) · [Centrifugo](https://centrifugal.dev/) · [sqlc](https://sqlc.dev/)
- [Clean Architecture](https://blog.cleancoder.com/uncle-bob/2012/08/13/the-clean-architecture.html) · [The Twelve-Factor App](https://12factor.net/)

## Лицензия

MIT License — см. [LICENSE](LICENSE).
