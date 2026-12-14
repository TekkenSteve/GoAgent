# Central LLM Hub with Bifrost + GoAgent Usage Facts

GoAgent is a **Durable Multi-Runtime Agent Workload Control Plane** — it does **not** embed an LLM SDK, provider price sheets, or model fallback logic inside its process. Instead, pair GoAgent with **[Bifrost](https://github.com/maximhq/bifrost)** as the **single central LLM Gateway hub** for every agent runtime in your fleet (Kardcraft LangGraph, AI SOC Python agents, Artex red-team tools, DSH/Claude Code, enterprise middle-platforms).

```mermaid
flowchart LR
    subgraph AGENTS["External Agent Runtimes (Python / TS / Go / LangGraph / DSH)"]
        A1["AI SOC Agent"]
        A2["Kardcraft LangGraph"]
        A3["Red-Team / Middle-Platform Agent"]
    end

    subgraph HUB["Central LLM Hub (Bifrost Gateway :8088)"]
        BF["Bifrost AI Gateway<br/>Web UI · Virtual Keys · Fallback<br/>Rate Limits · Budgets · Price Catalog"]
    end

    subgraph CP["GoAgent Control Plane (:8080)"]
        RUN["Runs / Plans / Governed Actions"]
        UF["POST /v1/agentos/usage-facts<br/>(Immutable nanoUSD Evidence + RLS)"]
    end

    CP -->|"Start / Signal / Control (HTTP/gRPC/Temporal)"| AGENTS
    AGENTS -->|"OPENAI_BASE_URL / ANTHROPIC_BASE_URL"| BF
    BF -->|"OpenAI / Anthropic / Gemini / DeepSeek / Ollama"| LLM["Upstream LLM Providers"]
    BF -.->|"Authoritative tokens + exact cost receipt"| UF
```

---

## 1. Start the Bifrost LLM Hub

Start Bifrost alongside your local GoAgent stack with one command:

```sh
make compose-up-gateway
```

- **Web UI & Admin**: `http://127.0.0.1:8088` — configure all providers (OpenAI, Anthropic, Gemini, DeepSeek, Bedrock, Ollama), model aliases, fallbacks, rate limits, and per-tenant Virtual Keys in **one place**.
- **OpenAI-compatible endpoint**: `http://127.0.0.1:8088/openai`
- **Anthropic-compatible endpoint**: `http://127.0.0.1:8088/anthropic`

## 2. Point Every Agent Runtime at the Single Hub

Instead of scattering API keys and fallback logic across every agent repo, every agent only needs two env vars:

```sh
export OPENAI_BASE_URL="http://127.0.0.1:8088/openai"
export OPENAI_API_KEY="<bifrost-virtual-key-for-project>"
```

## 3. Record Immutable Usage Evidence in GoAgent

After an LLM call (from a Bifrost post-hook/relay or from the external agent runtime), post the authoritative gateway receipt to GoAgent's tenant-isolated metering API (`migrations/metering/`):

```http
POST /v1/agentos/usage-facts
Authorization: Bearer <tenant-jwt>
Content-Type: application/json

{
  "fact_id": "bifrost-req-9f81c2",
  "project_id": "soc-prod",
  "run_id": "soc-alert-1042",
  "operation_id": "chat.completions",
  "invocation_id": "step-1-triage",
  "provider": "openai",
  "model": "gpt-5",
  "provider_request_id": "req_01J...",
  "raw_usage": {
    "prompt_tokens": 1240,
    "completion_tokens": 310,
    "total_tokens": 1550
  },
  "raw_cost_decimal": "0.00485",
  "price_version": "bifrost-catalog-2026-12",
  "pricing_state": "priced",
  "amount_nano_usd": 4850000
}
```

Key guarantees:
- **Zero price tables in GoAgent**: Bifrost owns model pricing and Virtual Key budgets; GoAgent records exact `amount_nano_usd` (or explicit `"pricing_state": "unpriced"` when unpriced).
- **Idempotent replay**: Re-posting the same `fact_id` with identical content converges with HTTP `200 OK` (`"replay": true`); conflicting content returns `409 Conflict`.
- **Tamper-evident & tenant-isolated**: `account_id` always comes from the authenticated JWT principal, rows are append-only (`usage_facts_immutable` trigger), and `migrations/rls/` enforces fail-closed row-level security.
- **Readback for audit / finance relays**: `GET /v1/agentos/usage-facts/{fact_id}?project_id=soc-prod`.

---

## 4. Production Deployment Checklist (`docker-compose.prod.yml`)

In production, `docker-compose.prod.yml` includes `bifrost` under `profiles: ["gateway"]` so teams can choose between:
- **Shared cluster-wide Bifrost** (recommended for multi-product orgs sharing one LLM hub across Kardcraft, AI SOC, Artex, and middle-platforms): omit `--profile gateway` and point all agent runtimes at your shared Bifrost cluster URL.
- **Co-deployed single-cluster Bifrost**: run `docker compose -f docker-compose.prod.yml --profile gateway up -d`.

Before enabling Bifrost in production, enforce all five guardrails:
1. **Pin the image tag or digest**: `docker-compose.prod.yml` pins `maximhq/bifrost:${BIFROST_VERSION:-v2.9.0}` — never deploy `:latest`.
2. **Never expose Bifrost directly to the public internet**: Bifrost serves both the LLM proxy and its Admin Web UI/Config API on port `8080`. Keep it on the internal `app_network` (`http://bifrost:8080`) for agent workloads and front Admin UI access strictly via private VPN, bastion, or authenticated internal ingress.
3. **Require Virtual Keys per tenant/project**: enforce per-project budgets, model allowlists, and rate limits in Bifrost so a runaway agent cannot drain upstream provider accounts.
4. **Use managed Postgres + Redis for multi-replica HA**: the default `/app/data` volume uses local SQLite, which is suitable only for single-node deployments. Multi-replica Bifrost requires an external Postgres config store and Redis for distributed rate limiting/caching.
5. **Feed authoritative receipts into GoAgent**: forward Bifrost completion receipts to `POST /v1/agentos/usage-facts` so usage evidence stays linked to `run_id` / `plan_id` inside GoAgent's tenant-isolated audit trail.
