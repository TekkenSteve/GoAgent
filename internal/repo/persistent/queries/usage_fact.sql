-- name: InsertUsageFact :one
INSERT INTO usage_facts (
 account_id, fact_id, project_id, run_id, plan_id, node_id, operation_id,
 invocation_id, provider, model, provider_request_id, raw_usage, raw_cost_decimal,
 price_version, pricing_state, amount_nano_usd, payload_digest
) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
ON CONFLICT (account_id, fact_id) DO NOTHING
RETURNING *;

-- name: GetUsageFact :one
SELECT * FROM usage_facts
WHERE account_id = $1 AND fact_id = $2;

-- name: CountUsageFacts :one
SELECT count(*) FROM usage_facts WHERE account_id = $1;
