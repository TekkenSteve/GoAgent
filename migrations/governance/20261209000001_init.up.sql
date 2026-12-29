-- GoAgent Governance & Durable Process Plane schema (processes, ledger, governed actions, worksets, tool idempotency).
-- Schema-agnostic and foreign-key-free.

--
-- Name: agentos_tool_idempotency; Type: TABLE; Owner: -
--

CREATE TABLE agentos_tool_idempotency (
    key text NOT NULL,
    run_id text NOT NULL,
    tool_call_id text NOT NULL,
    tool_name text NOT NULL,
    output jsonb NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

--
-- Name: governed_action_status_updates; Type: TABLE; Owner: -
--

CREATE TABLE governed_action_status_updates (
    action_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    idempotency_key text NOT NULL,
    status_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT governed_action_status_updates_idempotency_key_required CHECK ((idempotency_key <> ''::text))
);

--
-- Name: governed_actions; Type: TABLE; Owner: -
--

CREATE TABLE governed_actions (
    action_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    process_id text DEFAULT ''::text NOT NULL,
    resource_kind text DEFAULT ''::text NOT NULL,
    resource_id text DEFAULT ''::text NOT NULL,
    kind text NOT NULL,
    lifecycle_state text NOT NULL,
    idempotency_key text NOT NULL,
    spec_json jsonb NOT NULL,
    status_json jsonb NOT NULL,
    requested_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT governed_actions_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT governed_actions_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT governed_actions_kind_required CHECK ((kind <> ''::text)),
    CONSTRAINT governed_actions_lifecycle_required CHECK ((lifecycle_state <> ''::text)),
    CONSTRAINT governed_actions_project_id_required CHECK ((project_id <> ''::text))
);

--
-- Name: ledger_entries; Type: TABLE; Owner: -
--

CREATE TABLE ledger_entries (
    entry_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    process_id text DEFAULT ''::text NOT NULL,
    resource_kind text DEFAULT ''::text NOT NULL,
    resource_id text DEFAULT ''::text NOT NULL,
    kind text NOT NULL,
    sequence bigint NOT NULL,
    idempotency_key text NOT NULL,
    entry_json jsonb NOT NULL,
    occurred_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ledger_entries_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT ledger_entries_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT ledger_entries_kind_required CHECK ((kind <> ''::text)),
    CONSTRAINT ledger_entries_project_id_required CHECK ((project_id <> ''::text))
);

--
-- Name: process_events; Type: TABLE; Owner: -
--

CREATE TABLE process_events (
    event_id text NOT NULL,
    process_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    resource_kind text NOT NULL,
    resource_id text NOT NULL,
    event_type text NOT NULL,
    sequence bigint NOT NULL,
    idempotency_key text NOT NULL,
    payload_json jsonb DEFAULT '{}'::jsonb NOT NULL,
    event_json jsonb NOT NULL,
    "timestamp" timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT process_events_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT process_events_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT process_events_project_id_required CHECK ((project_id <> ''::text)),
    CONSTRAINT process_events_resource_identity_required CHECK (((resource_kind <> ''::text) AND (resource_id <> ''::text)))
);

--
-- Name: process_status_updates; Type: TABLE; Owner: -
--

CREATE TABLE process_status_updates (
    process_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    idempotency_key text NOT NULL,
    status_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT process_status_updates_idempotency_key_required CHECK ((idempotency_key <> ''::text))
);

--
-- Name: processes; Type: TABLE; Owner: -
--

CREATE TABLE processes (
    process_id text NOT NULL,
    kind text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    resource_kind text NOT NULL,
    resource_id text NOT NULL,
    idempotency_key text NOT NULL,
    lifecycle_state text NOT NULL,
    reason text DEFAULT ''::text NOT NULL,
    spec_json jsonb NOT NULL,
    status_json jsonb NOT NULL,
    event_sequence bigint DEFAULT 0 NOT NULL,
    requested_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT processes_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT processes_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT processes_project_id_required CHECK ((project_id <> ''::text)),
    CONSTRAINT processes_resource_identity_required CHECK (((resource_kind <> ''::text) AND (resource_id <> ''::text)))
);

--
-- Name: workset_chunk_results; Type: TABLE; Owner: -
--

CREATE TABLE workset_chunk_results (
    workset_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    chunk_id text NOT NULL,
    idempotency_key text NOT NULL,
    result_json jsonb NOT NULL,
    status_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workset_chunk_results_chunk_id_required CHECK ((chunk_id <> ''::text)),
    CONSTRAINT workset_chunk_results_idempotency_key_required CHECK ((idempotency_key <> ''::text))
);

--
-- Name: workset_status_updates; Type: TABLE; Owner: -
--

CREATE TABLE workset_status_updates (
    workset_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    idempotency_key text NOT NULL,
    status_json jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workset_status_updates_idempotency_key_required CHECK ((idempotency_key <> ''::text))
);

--
-- Name: worksets; Type: TABLE; Owner: -
--

CREATE TABLE worksets (
    workset_id text NOT NULL,
    account_id text NOT NULL,
    project_id text NOT NULL,
    process_id text DEFAULT ''::text NOT NULL,
    resource_kind text DEFAULT ''::text NOT NULL,
    resource_id text DEFAULT ''::text NOT NULL,
    kind text NOT NULL,
    lifecycle_state text NOT NULL,
    idempotency_key text NOT NULL,
    spec_json jsonb NOT NULL,
    status_json jsonb NOT NULL,
    requested_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT worksets_account_id_required CHECK ((account_id <> ''::text)),
    CONSTRAINT worksets_idempotency_key_required CHECK ((idempotency_key <> ''::text)),
    CONSTRAINT worksets_kind_required CHECK ((kind <> ''::text)),
    CONSTRAINT worksets_lifecycle_required CHECK ((lifecycle_state <> ''::text)),
    CONSTRAINT worksets_project_id_required CHECK ((project_id <> ''::text))
);

--
-- Name: agentos_tool_idempotency agentos_tool_idempotency_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY agentos_tool_idempotency
    ADD CONSTRAINT agentos_tool_idempotency_pkey PRIMARY KEY (key);

--
-- Name: governed_action_status_updates governed_action_status_updates_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY governed_action_status_updates
    ADD CONSTRAINT governed_action_status_updates_pkey PRIMARY KEY (account_id, project_id, action_id, idempotency_key);

--
-- Name: governed_actions governed_actions_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY governed_actions
    ADD CONSTRAINT governed_actions_pkey PRIMARY KEY (action_id);

--
-- Name: ledger_entries ledger_entries_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY ledger_entries
    ADD CONSTRAINT ledger_entries_pkey PRIMARY KEY (entry_id);

--
-- Name: process_events process_events_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY process_events
    ADD CONSTRAINT process_events_pkey PRIMARY KEY (event_id);

--
-- Name: process_events process_events_process_id_sequence_key; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY process_events
    ADD CONSTRAINT process_events_process_id_sequence_key UNIQUE (process_id, sequence);

--
-- Name: process_status_updates process_status_updates_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY process_status_updates
    ADD CONSTRAINT process_status_updates_pkey PRIMARY KEY (account_id, project_id, process_id, idempotency_key);

--
-- Name: processes processes_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY processes
    ADD CONSTRAINT processes_pkey PRIMARY KEY (process_id);

--
-- Name: workset_chunk_results workset_chunk_results_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY workset_chunk_results
    ADD CONSTRAINT workset_chunk_results_pkey PRIMARY KEY (account_id, project_id, workset_id, chunk_id, idempotency_key);

--
-- Name: workset_status_updates workset_status_updates_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY workset_status_updates
    ADD CONSTRAINT workset_status_updates_pkey PRIMARY KEY (account_id, project_id, workset_id, idempotency_key);

--
-- Name: worksets worksets_pkey; Type: CONSTRAINT; Owner: -
--

ALTER TABLE ONLY worksets
    ADD CONSTRAINT worksets_pkey PRIMARY KEY (workset_id);

--
-- Name: idx_agentos_tool_idempotency_created_at; Type: INDEX; Owner: -
--

CREATE INDEX idx_agentos_tool_idempotency_created_at ON agentos_tool_idempotency USING btree (created_at);

--
-- Name: idx_governed_actions_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_governed_actions_idempotency_key ON governed_actions USING btree (account_id, project_id, idempotency_key);

--
-- Name: idx_governed_actions_kind; Type: INDEX; Owner: -
--

CREATE INDEX idx_governed_actions_kind ON governed_actions USING btree (account_id, project_id, kind);

--
-- Name: idx_governed_actions_lifecycle; Type: INDEX; Owner: -
--

CREATE INDEX idx_governed_actions_lifecycle ON governed_actions USING btree (account_id, project_id, lifecycle_state);

--
-- Name: idx_governed_actions_process; Type: INDEX; Owner: -
--

CREATE INDEX idx_governed_actions_process ON governed_actions USING btree (account_id, project_id, process_id);

--
-- Name: idx_governed_actions_resource; Type: INDEX; Owner: -
--

CREATE INDEX idx_governed_actions_resource ON governed_actions USING btree (account_id, project_id, resource_kind, resource_id);

--
-- Name: idx_governed_actions_tenant_action; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_governed_actions_tenant_action ON governed_actions USING btree (account_id, project_id, action_id);

--
-- Name: idx_ledger_entries_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_ledger_entries_idempotency_key ON ledger_entries USING btree (account_id, project_id, idempotency_key);

--
-- Name: idx_ledger_entries_kind; Type: INDEX; Owner: -
--

CREATE INDEX idx_ledger_entries_kind ON ledger_entries USING btree (account_id, project_id, kind, sequence);

--
-- Name: idx_ledger_entries_process; Type: INDEX; Owner: -
--

CREATE INDEX idx_ledger_entries_process ON ledger_entries USING btree (account_id, project_id, process_id, sequence);

--
-- Name: idx_ledger_entries_resource; Type: INDEX; Owner: -
--

CREATE INDEX idx_ledger_entries_resource ON ledger_entries USING btree (account_id, project_id, resource_kind, resource_id, sequence);

--
-- Name: idx_ledger_entries_sequence; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_ledger_entries_sequence ON ledger_entries USING btree (account_id, project_id, sequence);

--
-- Name: idx_process_events_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_process_events_idempotency_key ON process_events USING btree (account_id, project_id, process_id, idempotency_key);

--
-- Name: idx_process_events_scope; Type: INDEX; Owner: -
--

CREATE INDEX idx_process_events_scope ON process_events USING btree (account_id, project_id, process_id, sequence);

--
-- Name: idx_process_events_type; Type: INDEX; Owner: -
--

CREATE INDEX idx_process_events_type ON process_events USING btree (event_type);

--
-- Name: idx_processes_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_processes_idempotency_key ON processes USING btree (account_id, project_id, idempotency_key);

--
-- Name: idx_processes_lifecycle; Type: INDEX; Owner: -
--

CREATE INDEX idx_processes_lifecycle ON processes USING btree (lifecycle_state);

--
-- Name: idx_processes_resource; Type: INDEX; Owner: -
--

CREATE INDEX idx_processes_resource ON processes USING btree (account_id, project_id, resource_kind, resource_id);

--
-- Name: idx_processes_tenant_process; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_processes_tenant_process ON processes USING btree (account_id, project_id, process_id);

--
-- Name: idx_worksets_idempotency_key; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_worksets_idempotency_key ON worksets USING btree (account_id, project_id, idempotency_key);

--
-- Name: idx_worksets_kind; Type: INDEX; Owner: -
--

CREATE INDEX idx_worksets_kind ON worksets USING btree (account_id, project_id, kind);

--
-- Name: idx_worksets_lifecycle; Type: INDEX; Owner: -
--

CREATE INDEX idx_worksets_lifecycle ON worksets USING btree (account_id, project_id, lifecycle_state);

--
-- Name: idx_worksets_process; Type: INDEX; Owner: -
--

CREATE INDEX idx_worksets_process ON worksets USING btree (account_id, project_id, process_id);

--
-- Name: idx_worksets_resource; Type: INDEX; Owner: -
--

CREATE INDEX idx_worksets_resource ON worksets USING btree (account_id, project_id, resource_kind, resource_id);

--
-- Name: idx_worksets_tenant_workset; Type: INDEX; Owner: -
--

CREATE UNIQUE INDEX idx_worksets_tenant_workset ON worksets USING btree (account_id, project_id, workset_id);
