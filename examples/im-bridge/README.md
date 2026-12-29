# Koishi + Satori → GoAgent IM Center Bridge Example

Zero-dependency Python bridge (~100 LOC) that receives Satori webhook events from Koishi (`make compose-up-im`) and forwards them into GoAgent's governed IM Center endpoints:

- `message-created` → `POST /v1/agentos/channels/inbound`
- `interaction/button` → `POST /v1/agentos/channels/approvals/callback`

## Run

```sh
export GOAGENT_URL="http://127.0.0.1:8080"
export GOAGENT_TOKEN="<gateway-jwt>"
export CHANNEL_INSTANCE_ID="feishu-soc-bot"

python3 examples/im-bridge/satori_bridge.py
```

Configure Koishi's `server-satori` webhook to POST events to `http://127.0.0.1:18095`. All group/DM routing, OpenFGA authorization, RPM rate limiting, MCP/Skill enrichment, and append-only audit logging happen inside GoAgent (see [`docs/architecture/im-center.md`](../../docs/architecture/im-center.md)).
