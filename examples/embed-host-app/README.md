# Embed GoAgent in a Go Host Application (`examples/embed-host-app`)

This example demonstrates how a Go host product (e.g., Kardcraft, an AI SOC backend, or an enterprise middle-platform) embeds GoAgent in ~20 lines using `agentos/temporal.OpenEmbeddedHost`:

- **Custom schema isolation**: Pass `?search_path=host_embed` in `PG_URL` so GoAgent tables never collide with your host application's tables.
- **Selective per-module installation**: Pass `WithEmbedModules(migrations.ModuleControl, migrations.ModuleGovernance, migrations.ModuleRLS)` — unused modules (`conversation`, `metering`) are never created or required.
- **Single Temporal client & clean teardown**: `OpenEmbeddedHost` shares one Temporal client across `host.Runs`, `host.Plans`, and `host.Processes`, released via one `host.Close()`.
- **External agent execution**: Routes work to your external HTTP/gRPC/DSH/Temporal agent backend with zero in-process LLM framework lock-in.

## Run

```sh
# Ensure schema exists in your Postgres instance:
#   CREATE SCHEMA IF NOT EXISTS host_embed;
PG_URL="postgres://user@127.0.0.1:15432/db?sslmode=disable&search_path=host_embed" \
TEMPORAL_ADDRESS="127.0.0.1:17233" \
AGENT_ENDPOINT="http://127.0.0.1:18090" \
  go run ./examples/embed-host-app
```
