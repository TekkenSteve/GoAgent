-- GoAgent Control Plane schema (runs, attempts, commands, outbox, plans, events, artifacts, audits, catalogs).
-- Schema-agnostic (respects search_path) and foreign-key-free for high write throughput and independent archival.
-- Pure append-only and identity-immutability guards stay in SQL; business state-machine transitions
-- live in Go repositories with optimistic SQL CAS.

--
-- Name: protect_agentos_run_events_append_only(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_agentos_run_events_append_only() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'agentos run events cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    RAISE EXCEPTION 'agentos run events cannot be updated'
        USING ERRCODE = '23514';
END;
$$;

--
-- Name: protect_artifacts_append_only(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_artifacts_append_only() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'artifacts cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    RAISE EXCEPTION 'artifacts cannot be updated'
        USING ERRCODE = '23514';
END;
$$;

--
-- Name: protect_audit_logs_append_only(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_audit_logs_append_only() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'audit logs cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    RAISE EXCEPTION 'audit logs cannot be updated'
        USING ERRCODE = '23514';
END;
$$;

--
-- Name: protect_plan_command_identity(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_plan_command_identity() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'plan commands cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.command_id IS DISTINCT FROM NEW.command_id
        OR OLD.plan_id IS DISTINCT FROM NEW.plan_id
        OR OLD.account_id IS DISTINCT FROM NEW.account_id
        OR OLD.project_id IS DISTINCT FROM NEW.project_id
        OR OLD.actor_id IS DISTINCT FROM NEW.actor_id
        OR OLD.action IS DISTINCT FROM NEW.action
        OR OLD.idempotency_key IS DISTINCT FROM NEW.idempotency_key
        OR OLD.payload_json IS DISTINCT FROM NEW.payload_json
        OR OLD.created_at IS DISTINCT FROM NEW.created_at THEN
        RAISE EXCEPTION 'plan command identity cannot be updated'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.status = 'delivered'
        AND OLD.failure_reason IS DISTINCT FROM NEW.failure_reason THEN
        RAISE EXCEPTION 'delivered plan command failure reason is terminal'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.status = NEW.status
        AND NEW.status <> 'failed'
        AND OLD.failure_reason IS DISTINCT FROM NEW.failure_reason THEN
        RAISE EXCEPTION 'plan command failure reason can only change with a failed lifecycle'
            USING ERRCODE = '23514';
    END IF;

    RETURN NEW;
END;
$$;

--
-- Name: protect_plan_events_append_only(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_plan_events_append_only() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'plan events cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    RAISE EXCEPTION 'plan events cannot be updated'
        USING ERRCODE = '23514';
END;
$$;

--
-- Name: protect_plan_identity(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_plan_identity() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'plan identity cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.plan_id IS DISTINCT FROM NEW.plan_id
        OR OLD.thread_id IS DISTINCT FROM NEW.thread_id
        OR OLD.account_id IS DISTINCT FROM NEW.account_id
        OR OLD.project_id IS DISTINCT FROM NEW.project_id
        OR OLD.idempotency_key IS DISTINCT FROM NEW.idempotency_key
        OR OLD.requested_at IS DISTINCT FROM NEW.requested_at
        OR OLD.created_at IS DISTINCT FROM NEW.created_at THEN
        RAISE EXCEPTION 'plan identity cannot be updated'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.spec_json->'plan_id' IS DISTINCT FROM NEW.spec_json->'plan_id'
        OR OLD.spec_json->'thread_id' IS DISTINCT FROM NEW.spec_json->'thread_id'
        OR OLD.spec_json->'account_id' IS DISTINCT FROM NEW.spec_json->'account_id'
        OR OLD.spec_json->'project_id' IS DISTINCT FROM NEW.spec_json->'project_id'
        OR OLD.spec_json->'idempotency_key' IS DISTINCT FROM NEW.spec_json->'idempotency_key'
        OR OLD.spec_json->'requested_at' IS DISTINCT FROM NEW.spec_json->'requested_at'
        OR OLD.spec_json->'inputs' IS DISTINCT FROM NEW.spec_json->'inputs'
        OR OLD.spec_json->'metadata' IS DISTINCT FROM NEW.spec_json->'metadata'
        OR OLD.spec_json->'policy' IS DISTINCT FROM NEW.spec_json->'policy' THEN
        RAISE EXCEPTION 'plan spec identity cannot be updated'
            USING ERRCODE = '23514';
    END IF;

    RETURN NEW;
END;
$$;

--
-- Name: protect_plan_metric_samples_append_only(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_plan_metric_samples_append_only() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'plan metric samples cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    RAISE EXCEPTION 'plan metric samples cannot be updated'
        USING ERRCODE = '23514';
END;
$$;

--
-- Name: protect_plan_node_identity(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_plan_node_identity() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'plan nodes cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.plan_id IS DISTINCT FROM NEW.plan_id
        OR OLD.node_id IS DISTINCT FROM NEW.node_id
        OR OLD.backend_kind IS DISTINCT FROM NEW.backend_kind
        OR OLD.backend_name IS DISTINCT FROM NEW.backend_name
        OR OLD.capability IS DISTINCT FROM NEW.capability
        OR OLD.created_at IS DISTINCT FROM NEW.created_at THEN
        RAISE EXCEPTION 'plan node identity cannot be updated'
            USING ERRCODE = '23514';
    END IF;

    RETURN NEW;
END;
$$;

--
-- Name: protect_run_backend_ownership(); Type: FUNCTION; Owner: -
--

CREATE FUNCTION protect_run_backend_ownership() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        RAISE EXCEPTION 'run backend ownership cannot be deleted'
            USING ERRCODE = '23514';
    END IF;

    IF OLD.run_id IS DISTINCT FROM NEW.run_id
        OR OLD.plan_id IS DISTINCT FROM NEW.plan_id
        OR OLD.node_id IS DISTINCT FROM NEW.node_id
        OR OLD.thread_id IS DISTINCT FROM NEW.thread_id
        OR OLD.account_id IS DISTINCT FROM NEW.account_id
        OR OLD.project_id IS DISTINCT FROM NEW.project_id
        OR OLD.backend_kind IS DISTINCT FROM NEW.backend_kind
        OR OLD.backend_name IS DISTINCT FROM NEW.backend_name
        OR OLD.idempotency_key IS DISTINCT FROM NEW.idempotency_key
        OR OLD.created_at IS DISTINCT FROM NEW.created_at THEN
        RAISE EXCEPTION 'run backend ownership identity cannot be updated'
            USING ERRCODE = '23514';
    END IF;

    RETURN NEW;
END;
$$;

--
-- Name: agentos_artifact_schemas; Type: TABLE; Owner: -
--

CREATE TABLE agentos_artifact_schemas (
    schema_ref text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    schema_json jsonb NOT NULL,
    schema_decl_json jsonb NOT NULL,
    idempotency_key text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agentos_artifact_schemas_idempotency_key_required CHECK ((idempotency_key <> ''::text))
);

--
-- Name: agentos_capabilities; Type: TABLE; Owner: -
--

CREATE TABLE agentos_capabilities (
    backend_kind text NOT NULL,
    backend_name text NOT NULL,
    capability_name text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    capability_json jsonb NOT NULL,
    idempotency_key text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agentos_capabilities_idempotency_key_required CHECK ((idempotency_key <> ''::text))
);

--
-- Name: agentos_run_event_outbox; Type: TABLE; Owner: -
--

CREATE TABLE agentos_run_event_outbox (
    run_id text NOT NULL,
    sequence bigint NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agentos_run_event_outbox_sequence_check CHECK ((sequence > 0))
);

--
-- Name: agentos_run_events; Type: TABLE; Owner: -
--

CREATE TABLE agentos_run_events (
    run_id text NOT NULL,
    sequence bigint NOT NULL,
    event_id text NOT NULL,
    event_type text NOT NULL,
    thread_id text DEFAULT ''::text NOT NULL,
    process_id text DEFAULT ''::text NOT NULL,
    source text DEFAULT ''::text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agentos_run_events_event_type_check CHECK ((event_type <> ''::text)),
    CONSTRAINT agentos_run_events_sequence_check CHECK ((sequence > 0))
);

--
-- Name: artifacts; Type: TABLE; Owner: -
--

CREATE TABLE artifacts (
    artifact_id text NOT NULL,
    plan_id text DEFAULT ''::text NOT NULL,
    node_id text,
    run_id text,
    name text NOT NULL,
    kind text NOT NULL,
    media_type text DEFAULT ''::text NOT NULL,
    uri text DEFAULT ''::text NOT NULL,
    size_bytes bigint DEFAULT 0 NOT NULL,
    digest text DEFAULT ''::text NOT NULL,
    metadata_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    idempotency_key text DEFAULT ''::text NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    CONSTRAINT artifacts_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT artifacts_artifact_id_required CHECK ((artifact_id <> ''::text)),
    CONSTRAINT artifacts_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT artifacts_kind_required CHECK ((kind <> ''::text)),
    CONSTRAINT artifacts_name_required CHECK ((name <> ''::text)),
    CONSTRAINT artifacts_node_run_pair CHECK ((((node_id IS NULL) AND (run_id IS NULL)) OR ((node_id IS NOT NULL) AND (run_id IS NOT NULL)))),
    CONSTRAINT artifacts_plan_id_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT artifacts_project_id_required CHECK ((project_id <> ''::text))
);

--
-- Name: audit_logs; Type: TABLE; Owner: -
--

CREATE TABLE audit_logs (
    audit_id text NOT NULL,
    plan_id text DEFAULT ''::text NOT NULL,
    run_id text,
    node_id text,
    actor_id text DEFAULT ''::text NOT NULL,
    action text NOT NULL,
    idempotency_key text DEFAULT ''::text NOT NULL,
    payload_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    prev_hash text DEFAULT ''::text NOT NULL,
    row_hash text DEFAULT ''::text NOT NULL,
    CONSTRAINT audit_logs_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT audit_logs_action_required CHECK ((action <> ''::text)),
    CONSTRAINT audit_logs_audit_id_required CHECK ((audit_id <> ''::text)),
    CONSTRAINT audit_logs_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT audit_logs_node_run_pair CHECK ((((node_id IS NULL) AND (run_id IS NULL)) OR ((node_id IS NOT NULL) AND (run_id IS NOT NULL)))),
    CONSTRAINT audit_logs_plan_id_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT audit_logs_project_id_required CHECK ((project_id <> ''::text))
);

--
-- Name: plan_commands; Type: TABLE; Owner: -
--

CREATE TABLE plan_commands (
    command_id text NOT NULL,
    plan_id text NOT NULL,
    actor_id text DEFAULT ''::text NOT NULL,
    action text NOT NULL,
    idempotency_key text NOT NULL,
    payload_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    status text NOT NULL,
    failure_reason text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    CONSTRAINT plan_commands_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT plan_commands_action_required CHECK ((action <> ''::text)),
    CONSTRAINT plan_commands_command_id_required CHECK ((command_id <> ''::text)),
    CONSTRAINT plan_commands_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT plan_commands_plan_id_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT plan_commands_project_id_required CHECK ((project_id <> ''::text)),
    CONSTRAINT plan_commands_status_valid CHECK ((status = ANY (ARRAY['pending'::text, 'delivered'::text, 'failed'::text])))
);

--
-- Name: plan_events; Type: TABLE; Owner: -
--

CREATE TABLE plan_events (
    event_id text NOT NULL,
    plan_id text NOT NULL,
    node_id text DEFAULT ''::text NOT NULL,
    run_id text DEFAULT ''::text NOT NULL,
    event_type text NOT NULL,
    sequence bigint NOT NULL,
    idempotency_key text DEFAULT ''::text NOT NULL,
    payload_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    event_json jsonb NOT NULL,
    "timestamp" timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    transition_snapshot_digest text DEFAULT ''::text NOT NULL,
    transition_snapshot_json jsonb,
    CONSTRAINT plan_events_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT plan_events_event_id_required CHECK ((event_id <> ''::text)),
    CONSTRAINT plan_events_event_json_identity_matches_columns CHECK (((event_json ? 'event_id'::text) AND (event_json ? 'event_type'::text) AND (event_json ? 'plan_id'::text) AND (event_json ? 'account_id'::text) AND (event_json ? 'project_id'::text) AND (event_json ? 'sequence'::text) AND (event_json ? 'timestamp'::text) AND ((event_json ->> 'event_id'::text) = event_id) AND ((event_json ->> 'event_type'::text) = event_type) AND ((event_json ->> 'plan_id'::text) = plan_id) AND ((event_json ->> 'account_id'::text) = account_id) AND ((event_json ->> 'project_id'::text) = project_id) AND (COALESCE((event_json ->> 'node_id'::text), ''::text) = node_id) AND (COALESCE((event_json ->> 'run_id'::text), ''::text) = run_id) AND (((event_json ->> 'sequence'::text))::bigint = sequence) AND (((event_json ->> 'timestamp'::text))::timestamp with time zone = "timestamp"))),
    CONSTRAINT plan_events_event_type_required CHECK ((event_type <> ''::text)),
    CONSTRAINT plan_events_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT plan_events_payload_json_matches_event CHECK ((COALESCE((event_json -> 'payload'::text), '{}'::jsonb) = payload_json)),
    CONSTRAINT plan_events_plan_id_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT plan_events_project_id_required CHECK ((project_id <> ''::text)),
    CONSTRAINT plan_events_sequence_positive CHECK ((sequence > 0)),
    CONSTRAINT plan_events_transition_snapshot_pair CHECK ((((transition_snapshot_digest = ''::text) AND (transition_snapshot_json IS NULL)) OR ((transition_snapshot_digest <> ''::text) AND (transition_snapshot_json IS NOT NULL))))
);

--
-- Name: plan_metric_checkpoints; Type: TABLE; Owner: -
--

CREATE TABLE plan_metric_checkpoints (
    exporter_id text NOT NULL,
    plan_id text NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    sequence bigint DEFAULT 0 NOT NULL,
    projection_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT plan_metric_checkpoints_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT plan_metric_checkpoints_exporter_required CHECK ((exporter_id <> ''::text)),
    CONSTRAINT plan_metric_checkpoints_plan_id_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT plan_metric_checkpoints_project_id_required CHECK ((project_id <> ''::text)),
    CONSTRAINT plan_metric_checkpoints_sequence_non_negative CHECK ((sequence >= 0))
);

--
-- Name: plan_metric_samples; Type: TABLE; Owner: -
--

CREATE TABLE plan_metric_samples (
    metric_name text NOT NULL,
    plan_id text NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    node_id text DEFAULT ''::text NOT NULL,
    run_id text DEFAULT ''::text NOT NULL,
    event_id text NOT NULL,
    sequence bigint NOT NULL,
    value double precision NOT NULL,
    unit text NOT NULL,
    labels_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    sample_timestamp timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT plan_metric_samples_account_required CHECK ((account_id <> ''::text)),
    CONSTRAINT plan_metric_samples_event_required CHECK ((event_id <> ''::text)),
    CONSTRAINT plan_metric_samples_metric_required CHECK ((metric_name <> ''::text)),
    CONSTRAINT plan_metric_samples_plan_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT plan_metric_samples_project_required CHECK ((project_id <> ''::text)),
    CONSTRAINT plan_metric_samples_sequence_positive CHECK ((sequence > 0)),
    CONSTRAINT plan_metric_samples_unit_required CHECK ((unit <> ''::text))
);

--
-- Name: plan_nodes; Type: TABLE; Owner: -
--

CREATE TABLE plan_nodes (
    plan_id text NOT NULL,
    node_id text NOT NULL,
    run_id text DEFAULT ''::text NOT NULL,
    backend_kind text DEFAULT ''::text NOT NULL,
    backend_name text DEFAULT ''::text NOT NULL,
    capability text DEFAULT ''::text NOT NULL,
    lifecycle_state text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    reason text DEFAULT ''::text NOT NULL,
    status_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT plan_nodes_attempts_non_negative CHECK ((attempts >= 0)),
    CONSTRAINT plan_nodes_lifecycle_state_required CHECK ((lifecycle_state <> ''::text)),
    CONSTRAINT plan_nodes_node_id_required CHECK ((node_id <> ''::text)),
    CONSTRAINT plan_nodes_plan_id_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT plan_nodes_status_json_matches_columns CHECK (((status_json ? 'node_id'::text) AND (status_json ? 'backend'::text) AND (status_json ? 'lifecycle_state'::text) AND ((status_json ->> 'node_id'::text) = node_id) AND (COALESCE((status_json ->> 'run_id'::text), ''::text) = run_id) AND (((status_json -> 'backend'::text) ->> 'kind'::text) = backend_kind) AND (((status_json -> 'backend'::text) ->> 'name'::text) = backend_name) AND ((status_json ->> 'lifecycle_state'::text) = lifecycle_state) AND (COALESCE(((status_json ->> 'attempts'::text))::integer, 0) = attempts) AND (COALESCE((status_json ->> 'reason'::text), ''::text) = reason)))
);

--
-- Name: plans; Type: TABLE; Owner: -
--

CREATE TABLE plans (
    plan_id text NOT NULL,
    thread_id text DEFAULT ''::text NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    idempotency_key text DEFAULT ''::text NOT NULL,
    lifecycle_state text NOT NULL,
    reason text DEFAULT ''::text NOT NULL,
    spec_json jsonb NOT NULL,
    status_json jsonb NOT NULL,
    event_sequence bigint DEFAULT 0 NOT NULL,
    requested_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT plans_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT plans_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT plans_lifecycle_state_required CHECK ((lifecycle_state <> ''::text)),
    CONSTRAINT plans_plan_id_required CHECK ((plan_id <> ''::text)),
    CONSTRAINT plans_project_id_required CHECK ((project_id <> ''::text)),
    CONSTRAINT plans_spec_json_identity_matches_columns CHECK (((spec_json ? 'plan_id'::text) AND (spec_json ? 'account_id'::text) AND (spec_json ? 'project_id'::text) AND (spec_json ? 'idempotency_key'::text) AND ((spec_json ->> 'plan_id'::text) = plan_id) AND (COALESCE((spec_json ->> 'thread_id'::text), ''::text) = thread_id) AND ((spec_json ->> 'account_id'::text) = account_id) AND ((spec_json ->> 'project_id'::text) = project_id) AND ((spec_json ->> 'idempotency_key'::text) = idempotency_key) AND (((requested_at IS NULL) AND ((NOT (spec_json ? 'requested_at'::text)) OR ((spec_json ->> 'requested_at'::text) = '0001-01-01T00:00:00Z'::text))) OR ((requested_at IS NOT NULL) AND (spec_json ? 'requested_at'::text) AND (((spec_json ->> 'requested_at'::text))::timestamp with time zone = requested_at))))),
    CONSTRAINT plans_status_json_matches_columns CHECK (((status_json ? 'plan_id'::text) AND (status_json ? 'lifecycle_state'::text) AND ((status_json ->> 'plan_id'::text) = plan_id) AND ((status_json ->> 'lifecycle_state'::text) = lifecycle_state) AND (COALESCE((status_json ->> 'reason'::text), ''::text) = reason)))
);

--
-- Name: run_backend_index; Type: TABLE; Owner: -
--

CREATE TABLE run_backend_index (
    run_id text NOT NULL,
    plan_id text,
    node_id text,
    thread_id text DEFAULT ''::text NOT NULL,
    account_id text DEFAULT ''::text NOT NULL,
    project_id text DEFAULT ''::text NOT NULL,
    backend_kind text NOT NULL,
    backend_name text NOT NULL,
    idempotency_key text DEFAULT ''::text NOT NULL,
    lifecycle_state text DEFAULT 'created'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT run_backend_index_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT run_backend_index_backend_kind_required CHECK ((backend_kind <> ''::text)),
    CONSTRAINT run_backend_index_backend_name_required CHECK ((backend_name <> ''::text)),
    CONSTRAINT run_backend_index_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT run_backend_index_lifecycle_state_required CHECK ((lifecycle_state <> ''::text)),
    CONSTRAINT run_backend_index_plan_node_pair CHECK ((((plan_id IS NULL) AND (node_id IS NULL)) OR ((plan_id IS NOT NULL) AND (node_id IS NOT NULL)))),
    CONSTRAINT run_backend_index_project_id_required CHECK ((project_id <> ''::text)),
    CONSTRAINT run_backend_index_run_id_required CHECK ((run_id <> ''::text))
);

--
-- Name: agentos_artifact_schemas agentos_artifact_schemas_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_artifact_schemas
    ADD CONSTRAINT agentos_artifact_schemas_pkey PRIMARY KEY (schema_ref);

--
-- Name: agentos_capabilities agentos_capabilities_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_capabilities
    ADD CONSTRAINT agentos_capabilities_pkey PRIMARY KEY (backend_kind, backend_name, capability_name);

--
-- Name: agentos_run_event_outbox agentos_run_event_outbox_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_run_event_outbox
    ADD CONSTRAINT agentos_run_event_outbox_pkey PRIMARY KEY (run_id, sequence);

--
-- Name: agentos_run_events agentos_run_events_event_id_key; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_run_events
    ADD CONSTRAINT agentos_run_events_event_id_key UNIQUE (event_id);

--
-- Name: agentos_run_events agentos_run_events_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_run_events
    ADD CONSTRAINT agentos_run_events_pkey PRIMARY KEY (run_id, sequence);

--
-- Name: artifacts artifacts_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY artifacts
    ADD CONSTRAINT artifacts_pkey PRIMARY KEY (artifact_id);

--
-- Name: audit_logs audit_logs_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY audit_logs
    ADD CONSTRAINT audit_logs_pkey PRIMARY KEY (audit_id);

--
-- Name: plan_commands plan_commands_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plan_commands
    ADD CONSTRAINT plan_commands_pkey PRIMARY KEY (command_id);

--
-- Name: plan_events plan_events_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plan_events
    ADD CONSTRAINT plan_events_pkey PRIMARY KEY (event_id);

--
-- Name: plan_events plan_events_plan_id_sequence_key; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plan_events
    ADD CONSTRAINT plan_events_plan_id_sequence_key UNIQUE (plan_id, sequence);

--
-- Name: plan_metric_checkpoints plan_metric_checkpoints_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plan_metric_checkpoints
    ADD CONSTRAINT plan_metric_checkpoints_pkey PRIMARY KEY (exporter_id, plan_id);

--
-- Name: plan_metric_samples plan_metric_samples_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plan_metric_samples
    ADD CONSTRAINT plan_metric_samples_pkey PRIMARY KEY (metric_name, plan_id, node_id, run_id, event_id, sequence);

--
-- Name: plan_nodes plan_nodes_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plan_nodes
    ADD CONSTRAINT plan_nodes_pkey PRIMARY KEY (plan_id, node_id);

--
-- Name: plans plans_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plans
    ADD CONSTRAINT plans_pkey PRIMARY KEY (plan_id);

--
-- Name: plans plans_tenant_plan_unique; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY plans
    ADD CONSTRAINT plans_tenant_plan_unique UNIQUE (account_id, project_id, plan_id);

--
-- Name: run_backend_index run_backend_index_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY run_backend_index
    ADD CONSTRAINT run_backend_index_pkey PRIMARY KEY (run_id);

--
-- Name: run_backend_index run_backend_index_plan_node_run_unique; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY run_backend_index
    ADD CONSTRAINT run_backend_index_plan_node_run_unique UNIQUE (plan_id, node_id, run_id);

--
-- Name: idx_agentos_artifact_schemas_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_agentos_artifact_schemas_idempotency_key ON agentos_artifact_schemas USING btree (idempotency_key);

--
-- Name: idx_agentos_capabilities_backend; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_capabilities_backend ON agentos_capabilities USING btree (backend_kind, backend_name);

--
-- Name: idx_agentos_capabilities_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_agentos_capabilities_idempotency_key ON agentos_capabilities USING btree (idempotency_key);

--
-- Name: idx_agentos_run_event_outbox_ready; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_run_event_outbox_ready ON agentos_run_event_outbox USING btree (available_at, created_at);

--
-- Name: idx_agentos_run_events_thread; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_run_events_thread ON agentos_run_events USING btree (thread_id, sequence);

--
-- Name: idx_artifacts_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_artifacts_idempotency_key ON artifacts USING btree (account_id, project_id, plan_id, idempotency_key);

--
-- Name: idx_artifacts_plan_node; Type: INDEX; Owner: -
--

CREATE INDEX idx_artifacts_plan_node ON artifacts USING btree (plan_id, node_id);

--
-- Name: idx_artifacts_run_id; Type: INDEX; Owner: -
--

CREATE INDEX idx_artifacts_run_id ON artifacts USING btree (run_id);

--
-- Name: idx_artifacts_tenant_scope; Type: INDEX; Owner: -
--

CREATE INDEX idx_artifacts_tenant_scope ON artifacts USING btree (account_id, project_id, plan_id, node_id, run_id, created_at);

--
-- Name: idx_audit_logs_chain; Type: INDEX; Owner: -
--

CREATE INDEX idx_audit_logs_chain ON audit_logs USING btree (account_id, project_id, created_at, audit_id);

--
-- Name: idx_audit_logs_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_audit_logs_idempotency_key ON audit_logs USING btree (account_id, project_id, plan_id, idempotency_key);

--
-- Name: idx_audit_logs_plan; Type: INDEX; Owner: -
--

CREATE INDEX idx_audit_logs_plan ON audit_logs USING btree (plan_id, created_at);

--
-- Name: idx_audit_logs_tenant_scope; Type: INDEX; Owner: -
--

CREATE INDEX idx_audit_logs_tenant_scope ON audit_logs USING btree (account_id, project_id, plan_id, created_at);

--
-- Name: idx_plan_commands_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_plan_commands_idempotency_key ON plan_commands USING btree (account_id, project_id, plan_id, idempotency_key);

--
-- Name: idx_plan_commands_plan; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_commands_plan ON plan_commands USING btree (plan_id, created_at);

--
-- Name: idx_plan_commands_status; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_commands_status ON plan_commands USING btree (status, updated_at);

--
-- Name: idx_plan_commands_tenant_status; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_commands_tenant_status ON plan_commands USING btree (account_id, project_id, status, updated_at);

--
-- Name: idx_plan_events_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_plan_events_idempotency_key ON plan_events USING btree (account_id, project_id, plan_id, idempotency_key);

--
-- Name: idx_plan_events_scope; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_events_scope ON plan_events USING btree (plan_id, node_id, run_id, sequence);

--
-- Name: idx_plan_events_tenant_scope; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_events_tenant_scope ON plan_events USING btree (account_id, project_id, plan_id, sequence);

--
-- Name: idx_plan_events_type; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_events_type ON plan_events USING btree (event_type);

--
-- Name: idx_plan_metric_checkpoints_tenant; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_metric_checkpoints_tenant ON plan_metric_checkpoints USING btree (account_id, project_id, updated_at);

--
-- Name: idx_plan_metric_samples_name_time; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_metric_samples_name_time ON plan_metric_samples USING btree (metric_name, sample_timestamp);

--
-- Name: idx_plan_metric_samples_tenant_time; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_metric_samples_tenant_time ON plan_metric_samples USING btree (account_id, project_id, sample_timestamp);

--
-- Name: idx_plan_nodes_lifecycle; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_nodes_lifecycle ON plan_nodes USING btree (lifecycle_state);

--
-- Name: idx_plan_nodes_run_id; Type: INDEX; Owner: -
--

CREATE INDEX idx_plan_nodes_run_id ON plan_nodes USING btree (run_id);

--
-- Name: idx_plans_account_project; Type: INDEX; Owner: -
--

CREATE INDEX idx_plans_account_project ON plans USING btree (account_id, project_id);

--
-- Name: idx_plans_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_plans_idempotency_key ON plans USING btree (account_id, project_id, idempotency_key);

--
-- Name: idx_plans_lifecycle; Type: INDEX; Owner: -
--

CREATE INDEX idx_plans_lifecycle ON plans USING btree (lifecycle_state);

--
-- Name: idx_plans_thread_id; Type: INDEX; Owner: -
--

CREATE INDEX idx_plans_thread_id ON plans USING btree (thread_id);

--
-- Name: idx_run_backend_index_backend; Type: INDEX; Owner: -
--

CREATE INDEX idx_run_backend_index_backend ON run_backend_index USING btree (backend_kind, backend_name);

--
-- Name: idx_run_backend_index_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_run_backend_index_idempotency_key ON run_backend_index USING btree (account_id, project_id, idempotency_key);

--
-- Name: idx_run_backend_index_lifecycle; Type: INDEX; Owner: -
--

CREATE INDEX idx_run_backend_index_lifecycle ON run_backend_index USING btree (lifecycle_state);

--
-- Name: idx_run_backend_index_plan_node; Type: INDEX; Owner: -
--

CREATE INDEX idx_run_backend_index_plan_node ON run_backend_index USING btree (plan_id, node_id);

--
-- Name: agentos_run_events agentos_run_events_append_only; Type: TRIGGER; Owner: -
--

CREATE TRIGGER agentos_run_events_append_only BEFORE DELETE OR UPDATE ON agentos_run_events FOR EACH ROW EXECUTE FUNCTION protect_agentos_run_events_append_only();

--
-- Name: artifacts artifacts_append_only; Type: TRIGGER; Owner: -
--

CREATE TRIGGER artifacts_append_only BEFORE DELETE OR UPDATE ON artifacts FOR EACH ROW EXECUTE FUNCTION protect_artifacts_append_only();

--
-- Name: audit_logs audit_logs_append_only; Type: TRIGGER; Owner: -
--

CREATE TRIGGER audit_logs_append_only BEFORE DELETE OR UPDATE ON audit_logs FOR EACH ROW EXECUTE FUNCTION protect_audit_logs_append_only();

--
-- Name: plan_commands plan_commands_delivered_audit; Type: TRIGGER; Owner: -
--

CREATE TRIGGER plan_commands_identity_immutable BEFORE DELETE OR UPDATE ON plan_commands FOR EACH ROW EXECUTE FUNCTION protect_plan_command_identity();

--
-- Name: plan_events plan_events_append_only; Type: TRIGGER; Owner: -
--

CREATE TRIGGER plan_events_append_only BEFORE DELETE OR UPDATE ON plan_events FOR EACH ROW EXECUTE FUNCTION protect_plan_events_append_only();

--
-- Name: plans plan_identity_immutable; Type: TRIGGER; Owner: -
--

CREATE TRIGGER plan_identity_immutable BEFORE DELETE OR UPDATE ON plans FOR EACH ROW EXECUTE FUNCTION protect_plan_identity();

--
-- Name: plan_metric_samples plan_metric_samples_append_only; Type: TRIGGER; Owner: -
--

CREATE TRIGGER plan_metric_samples_append_only BEFORE DELETE OR UPDATE ON plan_metric_samples FOR EACH ROW EXECUTE FUNCTION protect_plan_metric_samples_append_only();

--
-- Name: plan_nodes plan_node_identity_immutable; Type: TRIGGER; Owner: -
--

CREATE TRIGGER plan_node_identity_immutable BEFORE DELETE OR UPDATE ON plan_nodes FOR EACH ROW EXECUTE FUNCTION protect_plan_node_identity();

--
-- Name: run_backend_index run_backend_ownership_immutable; Type: TRIGGER; Owner: -
--

CREATE TRIGGER run_backend_ownership_immutable BEFORE DELETE OR UPDATE ON run_backend_index FOR EACH ROW EXECUTE FUNCTION protect_run_backend_ownership();

-- Run attempts: durable dispatch record per attempt.
CREATE TABLE run_attempts (
    attempt_id text PRIMARY KEY,
    run_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    backend_kind text NOT NULL,
    backend_name text NOT NULL,
    dispatch_state text NOT NULL,
    backend_task_id text NOT NULL DEFAULT '',
    dispatched_at timestamptz NOT NULL DEFAULT NOW(),
    receipt_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT NOW(),
    CONSTRAINT run_attempts_dispatch_state CHECK (
        dispatch_state IN ('dispatching', 'started', 'unknown', 'failed')
    )
);

CREATE INDEX idx_run_attempts_run ON run_attempts (run_id);

-- Run commands: durable control-intent record.
CREATE TABLE run_commands (
    command_id text PRIMARY KEY,
    run_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    operation text NOT NULL,
    state text NOT NULL,
    idempotency_key text NOT NULL DEFAULT '',
    reason text NOT NULL DEFAULT '',
    actor_id text NOT NULL DEFAULT '',
    requested_at timestamptz NOT NULL DEFAULT NOW(),
    delivered_at timestamptz,
    settled_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT NOW(),
    CONSTRAINT run_commands_state CHECK (
        state IN ('accepted', 'delivered', 'effect_observed', 'unsupported', 'failed')
    )
);

CREATE UNIQUE INDEX run_commands_idempotency
    ON run_commands (run_id, idempotency_key)
    WHERE idempotency_key <> '';

CREATE INDEX idx_run_commands_run ON run_commands (run_id);

-- Run dispatch outbox: durable dispatch intent for accepted runs.
CREATE TABLE run_dispatch_outbox (
    run_id text PRIMARY KEY,
    account_id text NOT NULL,
    project_id text NOT NULL,
    spec jsonb NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    last_error text NOT NULL DEFAULT '',
    available_at timestamptz NOT NULL DEFAULT NOW(),
    created_at timestamptz NOT NULL DEFAULT NOW(),
    updated_at timestamptz NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_run_dispatch_outbox_ready ON run_dispatch_outbox (available_at);
