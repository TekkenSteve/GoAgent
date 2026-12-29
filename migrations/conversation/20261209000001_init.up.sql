-- GoAgent Conversation library and built-in reference runner schema.
-- Schema-agnostic and foreign-key-free.

--
-- Name: agent_versions; Type: TABLE; Owner: -
--

CREATE TABLE agent_versions (
    version_id text NOT NULL,
    agent_id text NOT NULL,
    version_name character varying(255) DEFAULT ''::character varying NOT NULL,
    system_prompt text DEFAULT ''::text NOT NULL,
    model_ref character varying(255) DEFAULT ''::character varying NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    tool_bindings jsonb DEFAULT '[]'::jsonb NOT NULL,
    change_description text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: agentos_conversation_deferred_projections; Type: TABLE; Owner: -
--

CREATE TABLE agentos_conversation_deferred_projections (
    thread_id text NOT NULL,
    sequence bigint NOT NULL,
    run_id text NOT NULL,
    event_type text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: agentos_conversation_event_outbox; Type: TABLE; Owner: -
--

CREATE TABLE agentos_conversation_event_outbox (
    thread_id text NOT NULL,
    sequence bigint NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: agentos_conversation_events; Type: TABLE; Owner: -
--

CREATE TABLE agentos_conversation_events (
    thread_id text NOT NULL,
    sequence bigint NOT NULL,
    event_id text NOT NULL,
    run_id text NOT NULL,
    process_id text DEFAULT ''::text NOT NULL,
    source_event_id text DEFAULT ''::text NOT NULL,
    source_sequence bigint DEFAULT 0 NOT NULL,
    event_type text NOT NULL,
    occurred_at timestamp with time zone NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT agentos_conversation_events_sequence_check CHECK ((sequence > 0))
);

--
-- Name: agentos_conversation_runs; Type: TABLE; Owner: -
--

CREATE TABLE agentos_conversation_runs (
    run_id text NOT NULL,
    thread_id text NOT NULL,
    process_id text DEFAULT ''::text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    status text NOT NULL,
    outcome text DEFAULT ''::text NOT NULL,
    interrupt jsonb,
    error_code text DEFAULT ''::text NOT NULL,
    error_message text DEFAULT ''::text NOT NULL,
    idempotency_key text NOT NULL,
    resume_interrupt_id text DEFAULT ''::text NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    last_source_sequence bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone NOT NULL,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    last_activity_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agentos_conversation_runs_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'running'::text, 'completed'::text, 'interrupted'::text, 'cancelled'::text, 'error'::text])))
);

--
-- Name: agentos_messages; Type: TABLE; Owner: -
--

CREATE TABLE agentos_messages (
    message_id text NOT NULL,
    thread_id text NOT NULL,
    run_id text NOT NULL,
    process_id text DEFAULT ''::text NOT NULL,
    role text NOT NULL,
    content text DEFAULT ''::text NOT NULL,
    status text NOT NULL,
    attachments jsonb DEFAULT '[]'::jsonb NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT agentos_messages_role_check CHECK ((role = ANY (ARRAY['user'::text, 'assistant'::text, 'system'::text, 'tool'::text]))),
    CONSTRAINT agentos_messages_status_check CHECK ((status = ANY (ARRAY['streaming'::text, 'completed'::text, 'error'::text])))
);

--
-- Name: agentos_threads; Type: TABLE; Owner: -
--

CREATE TABLE agentos_threads (
    thread_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    next_sequence bigint DEFAULT 0 NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT agentos_threads_next_sequence_check CHECK ((next_sequence >= 0))
);

--
-- Name: agents; Type: TABLE; Owner: -
--

CREATE TABLE agents (
    agent_id text DEFAULT (gen_random_uuid())::text NOT NULL,
    account_id text NOT NULL,
    name character varying(255) NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    system_prompt text DEFAULT ''::text NOT NULL,
    model_ref character varying(255) DEFAULT ''::character varying NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    current_version text DEFAULT ''::text NOT NULL,
    is_default boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: workflow_templates; Type: TABLE; Owner: -
--

CREATE TABLE workflow_templates (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    account_id uuid NOT NULL,
    name character varying(255) NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    team_spec jsonb DEFAULT '{}'::jsonb NOT NULL,
    system_prompt text DEFAULT ''::text NOT NULL,
    default_model character varying(255) DEFAULT ''::character varying NOT NULL,
    tags text[] DEFAULT '{}'::text[] NOT NULL,
    is_enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: agent_versions agent_versions_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agent_versions
    ADD CONSTRAINT agent_versions_pkey PRIMARY KEY (version_id);

--
-- Name: agentos_conversation_deferred_projections agentos_conversation_deferred_projections_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_conversation_deferred_projections
    ADD CONSTRAINT agentos_conversation_deferred_projections_pkey PRIMARY KEY (thread_id, sequence);

--
-- Name: agentos_conversation_event_outbox agentos_conversation_event_outbox_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_conversation_event_outbox
    ADD CONSTRAINT agentos_conversation_event_outbox_pkey PRIMARY KEY (thread_id, sequence);

--
-- Name: agentos_conversation_events agentos_conversation_events_event_id_key; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_conversation_events
    ADD CONSTRAINT agentos_conversation_events_event_id_key UNIQUE (event_id);

--
-- Name: agentos_conversation_events agentos_conversation_events_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_conversation_events
    ADD CONSTRAINT agentos_conversation_events_pkey PRIMARY KEY (thread_id, sequence);

--
-- Name: agentos_conversation_runs agentos_conversation_runs_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_conversation_runs
    ADD CONSTRAINT agentos_conversation_runs_pkey PRIMARY KEY (run_id);

--
-- Name: agentos_conversation_runs agentos_conversation_runs_thread_id_idempotency_key_key; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_conversation_runs
    ADD CONSTRAINT agentos_conversation_runs_thread_id_idempotency_key_key UNIQUE (thread_id, idempotency_key);

--
-- Name: agentos_messages agentos_messages_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_messages
    ADD CONSTRAINT agentos_messages_pkey PRIMARY KEY (message_id);

--
-- Name: agentos_threads agentos_threads_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_threads
    ADD CONSTRAINT agentos_threads_pkey PRIMARY KEY (thread_id);

--
-- Name: agents agents_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agents
    ADD CONSTRAINT agents_pkey PRIMARY KEY (agent_id);

--
-- Name: workflow_templates workflow_templates_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY workflow_templates
    ADD CONSTRAINT workflow_templates_pkey PRIMARY KEY (id);

--
-- Name: idx_agent_versions_agent_id; Type: INDEX; Owner: -
--

CREATE INDEX idx_agent_versions_agent_id ON agent_versions USING btree (agent_id);

--
-- Name: idx_agentos_conversation_deferred_run; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_conversation_deferred_run ON agentos_conversation_deferred_projections USING btree (run_id);

--
-- Name: idx_agentos_conversation_event_outbox_ready; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_conversation_event_outbox_ready ON agentos_conversation_event_outbox USING btree (available_at, created_at);

--
-- Name: idx_agentos_conversation_events_run; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_conversation_events_run ON agentos_conversation_events USING btree (run_id, sequence);

--
-- Name: idx_agentos_conversation_events_source; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_agentos_conversation_events_source ON agentos_conversation_events USING btree (thread_id, source_event_id) WHERE (source_event_id <> ''::text);

--
-- Name: idx_agentos_conversation_runs_lease; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_conversation_runs_lease ON agentos_conversation_runs USING btree (last_activity_at) WHERE (status = 'running'::text);

--
-- Name: idx_agentos_conversation_runs_running; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_agentos_conversation_runs_running ON agentos_conversation_runs USING btree (thread_id) WHERE (status = 'running'::text);

--
-- Name: idx_agentos_conversation_runs_thread; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_conversation_runs_thread ON agentos_conversation_runs USING btree (thread_id, created_at, run_id);

--
-- Name: idx_agentos_messages_run; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_messages_run ON agentos_messages USING btree (run_id, created_at, message_id);

--
-- Name: idx_agentos_messages_thread; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_messages_thread ON agentos_messages USING btree (thread_id, created_at, message_id);

--
-- Name: idx_agentos_threads_tenant; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_threads_tenant ON agentos_threads USING btree (account_id, project_id, updated_at DESC);

--
-- Name: idx_agents_account_id; Type: INDEX; Owner: -
--

CREATE INDEX idx_agents_account_id ON agents USING btree (account_id);

--
-- Name: idx_workflow_templates_account_id; Type: INDEX; Owner: -
--

CREATE INDEX idx_workflow_templates_account_id ON workflow_templates USING btree (account_id);

--
-- Name: idx_workflow_templates_tags; Type: INDEX; Owner: -
--

CREATE INDEX idx_workflow_templates_tags ON workflow_templates USING gin (tags);
