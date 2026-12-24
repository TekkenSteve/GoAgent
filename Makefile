ifneq ($(wildcard .env),)
include .env
export
else
$(warning WARNING: .env file not found! Using .env.example)
include .env.example
export
endif

GO ?= go

BASE_STACK = docker compose -f docker-compose.dev.yml
HUB_PROFILES = --profile gateway --profile authz --profile im
INTEGRATION_TEST_STACK = $(BASE_STACK) -f docker-compose-integration-test.yml
ALL_STACK = $(INTEGRATION_TEST_STACK)

# HELP =================================================================================================================
# This will output the help for each task
# thanks to https://marmelab.com/blog/2016/02/29/auto-documented-makefile.html
.PHONY: help

help: ## Display this help screen
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

dev-secrets: ### create .env with freshly generated development credentials (run once)
	@if [ -f .env ]; then \
		echo ".env already exists; leaving it alone"; \
	else \
		cp .env.example .env; \
		{ \
			echo "CENTRIFUGO_API_KEY=$$(openssl rand -hex 16)"; \
			echo "CENTRIFUGO_ADMIN_PASSWORD=$$(openssl rand -hex 16)"; \
			echo "CENTRIFUGO_ADMIN_SECRET=$$(openssl rand -hex 16)"; \
		} >> .env; \
		echo "created .env with generated development credentials"; \
	fi
.PHONY: dev-secrets

compose-up: ### Start core dependencies (Postgres, Redis, Centrifugo, NATS, Temporal)
	$(BASE_STACK) up -d db redis centrifugo nats nats-create-streams temporal temporal-admin-tools temporal-create-namespace
.PHONY: compose-up

compose-up-gateway: ### Start standalone Bifrost AI Gateway + MCP hub on http://127.0.0.1:8088
	$(BASE_STACK) --profile gateway up -d bifrost
.PHONY: compose-up-gateway

compose-up-authz: ### Start OpenFGA authorization center on http://127.0.0.1:8085 (playground :3005)
	$(BASE_STACK) --profile authz up -d db openfga-init-db openfga-migrate openfga
.PHONY: compose-up-authz

compose-up-im: ### Start pure IM channel gateway (Koishi + Satori Web Console on http://127.0.0.1:5140)
	$(BASE_STACK) --profile im up -d koishi
.PHONY: compose-up-im

quickstart-demo: ### Run 5-minute crash-recovery & approval demo (Postgres + Temporal only)
	./scripts/quickstart-demo.sh
.PHONY: quickstart-demo

byo-agent-demo: ### Run Bring-Your-Own Python SOC agent demo over HTTP backend
	./scripts/byo-agent-demo.sh
.PHONY: byo-agent-demo

compose-up-all: ### Build, migrate, and start GoAgent core stack (app + nginx + dependencies)
	$(BASE_STACK) up --build -d
.PHONY: compose-up-all

compose-up-full: ### Build, migrate, bootstrap OpenFGA, and start GoAgent + ALL hubs (Bifrost, OpenFGA, Koishi IM)
	$(BASE_STACK) $(HUB_PROFILES) up --build -d
	@./scripts/openfga/bootstrap.sh --wait 30s
	@echo ""
	@echo "GoAgent full stack is up:"
	@echo "  GoAgent Swagger UI   : http://127.0.0.1:8080/swagger/index.html"
	@echo "  GoAgent Healthz      : http://127.0.0.1:8080/healthz"
	@echo "  Temporal Web UI      : http://127.0.0.1:8233"
	@echo "  Centrifugo Admin UI  : http://127.0.0.1:8000"
	@echo "  Bifrost LLM+MCP Hub  : http://127.0.0.1:8088  (first-boot setup token: $(or $(BIFROST_SETUP_TOKEN),goagent-dev-setup-token))"
	@echo "  OpenFGA Playground   : http://127.0.0.1:3005/playground  (API: http://127.0.0.1:8085)"
	@echo "  Koishi IM Console    : http://127.0.0.1:5140"
	@echo "  NATS Monitor         : http://127.0.0.1:8222"
.PHONY: compose-up-full

compose-up-integration-test: ### Run docker compose with integration test
	exit_code=0; \
	trap '$(ALL_STACK) down --remove-orphans' EXIT; \
	$(INTEGRATION_TEST_STACK) up --build --exit-code-from integration-test integration-test || exit_code=$$?; \
	exit $$exit_code
.PHONY: compose-up-integration-test

compose-up-mixed-backend-integration-test: ### Run docker compose mixed AgentOS RunPlan backend test
	exit_code=0; \
	trap '$(ALL_STACK) down --remove-orphans' EXIT; \
	GO_TEST_FLAGS="-v -run TestHTTPAgentOSRunPlanMixedBackendsV1 -count=1" \
	GO_TEST_PACKAGES="./integration-test" \
	$(INTEGRATION_TEST_STACK) up --build --exit-code-from integration-test integration-test || exit_code=$$?; \
	exit $$exit_code
.PHONY: compose-up-mixed-backend-integration-test

compose-down: ### Tear down docker compose stack including all optional platform hubs
	$(ALL_STACK) $(HUB_PROFILES) down --remove-orphans
.PHONY: compose-down

swag-v1: ### swag init
	$(GO) tool swag init --dir internal/controller/restapi,internal/controller/restapi/v1/request,internal/controller/restapi/v1/response,agentos \
		-g router.go --output docs --parseInternal --parseDependency
.PHONY: swag-v1

deps: ### deps tidy + verify
	$(GO) mod tidy && $(GO) mod verify
.PHONY: deps

deps-audit: ### check dependencies vulnerabilities
	$(GO) tool govulncheck ./...
.PHONY: deps-audit

fix-diff: ### Show code changes by `go fix`
	$(GO) fix -diff ./...
.PHONY: fix-diff

format: ### Run code formatter (this module only; archive/ is reference material)
	$(GO) fix ./...
	@dirs="$$($(GO) list -f '{{.Dir}}' ./... | sort -u)"; \
	$(GO) tool gofumpt -l -w $$dirs; \
	$(GO) tool gci write $$dirs --skip-generated -s standard -s default
.PHONY: format

run: deps swag-v1 ### swag run for API v1
	$(GO) mod download && \
	CGO_ENABLED=0 $(GO) run -tags migrate ./cmd/app
.PHONY: run

docker-rm-volume: ### remove docker volume
	docker volume rm go-clean-template_pg-data
.PHONY: docker-rm-volume

linter-golangci: ### check by golangci linter
	$(GO) tool golangci-lint run --timeout=15m
.PHONY: linter-golangci

linter-hadolint: ### check by hadolint linter
	git ls-files --exclude='Dockerfile*' --ignored | xargs hadolint
.PHONY: linter-hadolint

linter-dotenv: ### check by dotenv linter
	dotenv-linter
.PHONY: linter-dotenv

check-workflow-determinism: ### prevent forbidden non-determinism in workflow code
	./scripts/agentfw/check_workflow_determinism.sh .
.PHONY: check-workflow-determinism

check-import-boundary: ### enforce public AgentOS import boundaries
	./scripts/check_import_boundary.sh
.PHONY: check-import-boundary

agentos-plan-schema: ### generate AgentOS RunPlan JSON Schema
	$(GO) run ./cmd/agentos-plan schema --kind run-plan --out docs/schemas/run_plan.schema.json
	$(GO) run ./cmd/agentos-plan schema --kind plan-delta --out docs/schemas/plan_delta.schema.json
	$(GO) run ./cmd/agentos-plan schema --kind capability-catalog --out docs/schemas/capability_catalog.schema.json
	$(GO) run ./cmd/agentos-plan schema --kind artifact-schema-catalog --out docs/schemas/artifact_schema_catalog.schema.json
.PHONY: agentos-plan-schema

check-agentos-plan-schema: agentos-plan-schema ### verify committed AgentOS RunPlan schemas are current
	git diff --exit-code -- docs/schemas/run_plan.schema.json docs/schemas/plan_delta.schema.json docs/schemas/capability_catalog.schema.json docs/schemas/artifact_schema_catalog.schema.json
.PHONY: check-agentos-plan-schema

check-docs: ### verify contributor docs reference real paths and make targets
	./scripts/check_docs.sh
.PHONY: check-docs

api-surface: ### regenerate the public API surface snapshot (docs/api-surface)
	$(GO) run ./cmd/agentos-api -out docs/api-surface
.PHONY: api-surface

check-api-surface: api-surface ### fail when the public API surface snapshot is stale
	@git diff --exit-code -- docs/api-surface || (echo "api-surface is stale: run 'make api-surface' and commit the result" >&2; exit 1)
.PHONY: check-api-surface

agentfw-load-suite: ### run reproducible agent framework load/soak suites
	./scripts/agentfw/run_load_suites.sh
.PHONY: agentfw-load-suite

agentfw-security-suite: ### run agent framework security validation suites
	./scripts/agentfw/run_security_suites.sh
.PHONY: agentfw-security-suite

test: ### run test
	$(GO) test -v -race -covermode atomic -coverprofile=coverage.txt \
		./agentos/... ./internal/... ./pkg/... ./migrations/...
.PHONY: test

integration-test: ### run integration-test
	$(GO) clean -testcache && $(GO) test -v ./integration-test/...
.PHONY: integration-test

postgres-integration-test: ### run Postgres-backed AgentOS persistence integration tests
	@test -n "$(GOAGENT_POSTGRES_TEST_URL)" || (echo "GOAGENT_POSTGRES_TEST_URL is required" >&2; exit 1)
	$(GO) clean -testcache && $(GO) test -tags postgres_integration -v ./internal/repo/persistent
.PHONY: postgres-integration-test

mock: ### run mockgen
	$(GO) tool mockgen -source ./internal/repo/contracts.go -package usecase_test > ./internal/usecase/mocks_repo_test.go
	$(GO) tool mockgen -source ./internal/usecase/contracts.go -package usecase_test > ./internal/usecase/mocks_usecase_test.go
.PHONY: mock

sqlc: ### generate type-safe SQL bindings from queries/*.sql
	$(GO) tool sqlc generate
.PHONY: sqlc

sqlc-check: ### fail when generated SQL bindings are stale
	$(GO) tool sqlc generate
	@git diff --exit-code -- internal/repo/persistent/sqlcgen agentos/conversation/internal/convsql || (echo "sqlcgen is stale: run 'make sqlc' and commit the result" >&2; exit 1)
.PHONY: sqlc-check

MIGRATE_MODULE ?= control

migrate-create:  ### create new migration in migrations/<MIGRATE_MODULE> (default: control)
	migrate create -ext sql -dir migrations/$(MIGRATE_MODULE) '$(word 2,$(MAKECMDGOALS))'
.PHONY: migrate-create

migrate-up: ### apply per-module migrations via cmd/agentos-migrate
	$(GO) run ./cmd/agentos-migrate up
.PHONY: migrate-up

# The drill needs a database it may empty, so it reads its own variable rather
# than the .env PG_URL a developer points at their working data. It falls back
# to PG_URL for local convenience. A URL may carry its own parameters.
MIGRATION_DRILL_URL ?= $(PG_URL)
MIGRATION_DRILL_DSN = $(if $(findstring ?,$(MIGRATION_DRILL_URL)),$(MIGRATION_DRILL_URL),$(MIGRATION_DRILL_URL)?sslmode=disable)

migration-drill: ### roll every module migration back and re-apply it (MIGRATION_DRILL_URL)
	@test -n "$(MIGRATION_DRILL_URL)" || (echo "MIGRATION_DRILL_URL is required" >&2; exit 1)
	PG_URL='$(MIGRATION_DRILL_DSN)' $(GO) run ./cmd/agentos-migrate up
	PG_URL='$(MIGRATION_DRILL_DSN)' $(GO) run ./cmd/agentos-migrate down
	PG_URL='$(MIGRATION_DRILL_DSN)' $(GO) run ./cmd/agentos-migrate up
.PHONY: migration-drill

bin-deps: ### install tools
	$(GO) install tool
	$(GO) install -tags 'postgres' github.com/golang-migrate/migrate/v4/cmd/migrate
.PHONY: bin-deps

pre-commit: swag-v1 mock sqlc-check check-docs check-api-surface format linter-golangci test ### run pre-commit
.PHONY: pre-commit
