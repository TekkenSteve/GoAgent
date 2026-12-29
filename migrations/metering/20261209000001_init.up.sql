-- GoAgent immutable usage facts schema (module: metering).
-- Model routing, pricing tables, and billing belong to Bifrost or host finance
-- systems; GoAgent persists immutable usage evidence facts.
-- Schema-agnostic and foreign-key-free.

CREATE TABLE usage_facts (
    account_id text NOT NULL CHECK (btrim(account_id) <> ''),
    fact_id text NOT NULL CHECK (btrim(fact_id) <> ''),
    project_id text NOT NULL CHECK (btrim(project_id) <> ''),
    run_id text NOT NULL CHECK (btrim(run_id) <> ''),
    plan_id text NOT NULL,
    node_id text NOT NULL,
    CHECK ((btrim(plan_id) = '') = (btrim(node_id) = '')),
    operation_id text NOT NULL CHECK (btrim(operation_id) <> ''),
    invocation_id text NOT NULL CHECK (btrim(invocation_id) <> ''),
    provider text NOT NULL CHECK (btrim(provider) <> ''),
    model text NOT NULL CHECK (btrim(model) <> ''),
    provider_request_id text NOT NULL,
    raw_usage bytea NOT NULL CHECK (convert_from(raw_usage, 'UTF8')::json IS NOT NULL),
    raw_cost_decimal text NOT NULL CHECK (raw_cost_decimal = '' OR raw_cost_decimal ~ '^[0-9]+(\.[0-9]+)?$'),
    price_version text NOT NULL,
    pricing_state text NOT NULL,
    amount_nano_usd bigint,
    payload_digest text NOT NULL CHECK (length(payload_digest) = 64),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (account_id, fact_id),
    CHECK ((pricing_state = 'priced' AND amount_nano_usd IS NOT NULL AND amount_nano_usd >= 0 AND btrim(price_version) <> '')
        OR (pricing_state = 'unpriced' AND amount_nano_usd IS NULL))
);

CREATE INDEX usage_facts_project_receipts ON usage_facts (account_id, project_id, recorded_at, fact_id);

CREATE FUNCTION reject_usage_fact_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'usage facts are immutable' USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER usage_facts_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON usage_facts
    FOR EACH STATEMENT EXECUTE FUNCTION reject_usage_fact_mutation();
