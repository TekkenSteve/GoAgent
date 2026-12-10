-- Drop immutable usage facts schema.

DROP TRIGGER IF EXISTS usage_facts_immutable ON usage_facts;
DROP FUNCTION IF EXISTS reject_usage_fact_mutation();
DROP TABLE IF EXISTS usage_facts;
