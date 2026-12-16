package v1

const (
	// NEUTRAL is the CSS class name for the neutral gray visual state used by plan console controls and badges.
	NEUTRAL                = "neutral"
	agentOSPlanConsoleHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>AgentOS Plan Console - {{ .PlanID }}</title>
<style>
:root {
  color-scheme: light;
  --bg: #f6f8fb;
  --surface: #ffffff;
  --ink: #172033;
  --muted: #637083;
  --line: #d8dee8;
  --active: #2459d6;
  --success: #1f7a4d;
  --warning: #9a5b00;
  --danger: #b42318;
  --neutral: #57606f;
}
* { box-sizing: border-box; }
body {
  margin: 0;
  background: var(--bg);
  color: var(--ink);
  font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
  font-size: 14px;
  line-height: 1.45;
}
a { color: var(--active); text-decoration: none; }
a:hover { text-decoration: underline; }
button, input {
  font: inherit;
}
.shell {
  width: min(1440px, 100%);
  margin: 0 auto;
  padding: 20px;
}
.topbar {
  display: flex;
  gap: 16px;
  justify-content: space-between;
  align-items: flex-start;
  padding: 12px 0 18px;
  border-bottom: 1px solid var(--line);
}
.eyebrow {
  color: var(--muted);
  font-size: 12px;
  font-weight: 700;
  letter-spacing: 0;
  text-transform: uppercase;
}
h1, h2 {
  margin: 0;
  letter-spacing: 0;
}
h1 {
  font-size: clamp(22px, 3vw, 30px);
  line-height: 1.15;
  overflow-wrap: anywhere;
}
h2 {
  font-size: 16px;
}
.toolbar {
  display: flex;
  flex-wrap: wrap;
  justify-content: flex-end;
  align-items: end;
  gap: 8px;
  min-width: min(620px, 100%);
}
.field {
  display: grid;
  gap: 4px;
  color: var(--muted);
  font-size: 12px;
  font-weight: 700;
}
.field input {
  width: 180px;
  height: 34px;
  border: 1px solid var(--line);
  border-radius: 6px;
  padding: 6px 8px;
  background: var(--surface);
  color: var(--ink);
}
.reason-input {
  width: min(260px, 100%);
}
.button {
  min-height: 34px;
  border: 1px solid var(--line);
  border-radius: 6px;
  padding: 6px 10px;
  background: var(--surface);
  color: var(--ink);
  cursor: pointer;
  white-space: nowrap;
}
.button:hover { border-color: #aab4c3; }
.button:disabled { cursor: wait; opacity: .58; }
.button.primary { border-color: #b8c8f4; color: var(--active); }
.button.danger { border-color: #f0b8b3; color: var(--danger); }
.button.neutral { color: var(--neutral); }
.action-status {
  flex-basis: 100%;
  min-height: 20px;
  color: var(--muted);
  text-align: right;
  overflow-wrap: anywhere;
}
.summary {
  display: grid;
  grid-template-columns: repeat(6, minmax(0, 1fr));
  gap: 12px;
  padding: 16px 0;
  border-bottom: 1px solid var(--line);
}
.metric {
  min-width: 0;
  padding: 0 12px;
  border-left: 3px solid var(--line);
}
.metric strong {
  display: block;
  font-size: 18px;
  overflow-wrap: anywhere;
}
.metric span {
  color: var(--muted);
  font-size: 12px;
}
.section {
  padding: 18px 0;
  border-bottom: 1px solid var(--line);
}
.section-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 10px;
}
.node-lanes {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 8px;
  margin-bottom: 12px;
}
.graph-grid {
  display: grid;
  grid-template-columns: minmax(0, 2fr) minmax(280px, 1fr);
  gap: 12px;
}
.node-lane {
  min-height: 74px;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--surface);
  padding: 10px;
}
.node-lane .name {
  font-weight: 700;
  overflow-wrap: anywhere;
}
.node-lane .meta {
  margin-top: 4px;
  color: var(--muted);
  font-size: 12px;
  overflow-wrap: anywhere;
}
.edge-list {
  display: grid;
  gap: 8px;
}
.edge-row {
  min-height: 42px;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--surface);
  padding: 8px 10px;
}
.edge-row .route {
  font-weight: 700;
  overflow-wrap: anywhere;
}
.edge-row .meta {
  margin-top: 3px;
  color: var(--muted);
  font-size: 12px;
  overflow-wrap: anywhere;
}
.table-wrap {
  overflow-x: auto;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--surface);
}
table {
  width: 100%;
  border-collapse: collapse;
  min-width: 920px;
}
th, td {
  padding: 9px 10px;
  border-bottom: 1px solid var(--line);
  text-align: left;
  vertical-align: top;
}
th {
  color: var(--muted);
  font-size: 12px;
  font-weight: 700;
  background: #f9fafc;
}
td {
  overflow-wrap: anywhere;
}
tr:last-child td { border-bottom: 0; }
.pill {
  display: inline-flex;
  align-items: center;
  max-width: 100%;
  min-height: 24px;
  border-radius: 999px;
  padding: 2px 8px;
  border: 1px solid currentColor;
  font-size: 12px;
  font-weight: 700;
  line-height: 1.3;
  overflow-wrap: anywhere;
}
.pill.active { color: var(--active); }
.pill.success { color: var(--success); }
.pill.warning { color: var(--warning); }
.pill.danger { color: var(--danger); }
.pill.neutral, .pill.muted { color: var(--neutral); }
.chips {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}
.muted {
  color: var(--muted);
}
.mono {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, "Liberation Mono", monospace;
  font-size: 12px;
}
pre {
  max-width: 520px;
  max-height: 220px;
  margin: 0;
  overflow: auto;
  white-space: pre-wrap;
  word-break: break-word;
  color: #263244;
}
.empty {
  padding: 12px;
  color: var(--muted);
  border: 1px dashed var(--line);
  border-radius: 6px;
  background: var(--surface);
}
@media (max-width: 900px) {
  .topbar { display: grid; }
  .toolbar { justify-content: flex-start; min-width: 0; }
  .action-status { text-align: left; }
  .summary { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .graph-grid { grid-template-columns: 1fr; }
  .shell { padding: 14px; }
}
</style>
</head>
<body
  data-project-id="{{ .ProjectID }}"
  data-control-endpoint="{{ .ControlEndpoint }}"
  data-signal-endpoint="{{ .SignalEndpoint }}"
  data-payload-node-id-key="{{ .PayloadNodeIDKey }}"
  data-payload-reason-key="{{ .PayloadReasonKey }}">
<main class="shell">
  <header class="topbar">
    <div>
      <div class="eyebrow">AgentOS Plan Console</div>
      <h1>{{ .PlanID }}</h1>
    </div>
    <div class="toolbar" aria-label="Plan controls">
      <a class="mono" href="{{ .AuthorEndpoint }}">author</a>
      <label class="field">Actor ID
        <input id="actor-id" name="actor_id" autocomplete="off" required>
      </label>
      <label class="field">Reason
        <input id="signal-reason" class="reason-input" name="reason" autocomplete="off">
      </label>
      {{ range .Controls }}
      <button class="button {{ .Class }}" type="button" title="{{ .Title }}" data-control="{{ .Operation }}">{{ .Label }}</button>
      {{ end }}
      {{ range .PlanSignals }}
      <button class="button {{ .Class }}" type="button" title="{{ .Title }}" data-signal="{{ .SignalType }}">{{ .Label }}</button>
      {{ end }}
      <div id="action-status" class="action-status" role="status" aria-live="polite"></div>
    </div>
  </header>

  <section class="summary" aria-label="Plan summary">
    <div class="metric"><strong><span class="pill {{ .Status.StateClass }}">{{ .Status.LifecycleState }}</span></strong><span>Lifecycle</span></div>
    <div class="metric"><strong>{{ .Status.NodeCount }}</strong><span>Nodes</span></div>
    <div class="metric"><strong>{{ .Status.ActiveRunCount }}</strong><span>Active Runs</span></div>
    <div class="metric"><strong>{{ .Status.ArtifactCount }}</strong><span>Status Artifacts</span></div>
    <div class="metric"><strong>{{ .Status.SpentTokens }}</strong><span>Spent Tokens</span></div>
    <div class="metric"><strong>{{ .Status.SpentCents }}</strong><span>Spent Cents</span></div>
    <div class="metric"><strong>{{ .Status.UpdatedAt }}</strong><span>Updated</span></div>
  </section>

  {{ if .Status.Reason }}
  <section class="section">
    <div class="section-head"><h2>Failure Reason</h2></div>
    <div class="empty">{{ .Status.Reason }}</div>
  </section>
  {{ end }}

  <section class="section">
    <div class="section-head">
      <h2>Plan Graph</h2>
      <a class="mono" href="{{ .DescriptionEndpoint }}">description json</a>
    </div>
    {{ if .Nodes }}
    <div class="graph-grid">
      <div class="node-lanes" aria-label="Graph nodes">
        {{ range .Nodes }}
        <div class="node-lane">
          <div class="chips"><span class="pill {{ .StateClass }}">{{ .LifecycleState }}</span></div>
          <div class="name">{{ .NodeID }}</div>
          <div class="meta">{{ .Backend }}</div>
          {{ if .Capability }}<div class="meta">capability: {{ .Capability }}</div>{{ end }}
        </div>
        {{ end }}
      </div>
      <div class="edge-list" aria-label="Graph edges">
        {{ if .GraphEdges }}
        {{ range .GraphEdges }}
        <div class="edge-row">
          <div class="route mono">{{ .From }} -&gt; {{ .To }}</div>
          <div class="meta">{{ .On }} {{ if .Condition }}condition: {{ .Condition }}{{ end }} {{ if .MappingCount }}mappings: {{ .MappingCount }}{{ end }}</div>
        </div>
        {{ end }}
        {{ else }}
        <div class="empty">No edges.</div>
        {{ end }}
      </div>
    </div>
    {{ else }}
    <div class="empty">No graph nodes.</div>
    {{ end }}
  </section>

  <section class="section">
    <div class="section-head">
      <h2>Nodes</h2>
      <a class="mono" href="{{ .StatusEndpoint }}">status json</a>
    </div>
    {{ if .Nodes }}
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Node</th>
            <th>State</th>
            <th>Backend</th>
            <th>Capability</th>
            <th>Run</th>
            <th>Attempts</th>
            <th>Budget</th>
            <th>Artifacts</th>
            <th>Updated</th>
            <th>Reason</th>
            <th>Action</th>
          </tr>
        </thead>
        <tbody>
          {{ range .Nodes }}
          <tr>
            <td class="mono">{{ .NodeID }}</td>
            <td><span class="pill {{ .StateClass }}">{{ .LifecycleState }}</span></td>
            <td>{{ .Backend }}</td>
            <td>{{ .Capability }}</td>
            <td class="mono">{{ .RunID }}</td>
            <td>{{ .Attempts }}</td>
            <td>{{ .SpentTokens }} / {{ .SpentCents }}c</td>
            <td>{{ .ArtifactCount }}</td>
            <td>{{ .UpdatedAt }}</td>
            <td>{{ .Reason }}</td>
            <td>
              {{ if .CanRetry }}
              <button class="button primary" type="button" title="Retry failed node" data-signal="{{ $.RetrySignalType }}" data-node-id="{{ .NodeID }}">Retry</button>
              {{ else }}
              <span class="muted">-</span>
              {{ end }}
            </td>
          </tr>
          {{ end }}
        </tbody>
      </table>
    </div>
    {{ else }}
    <div class="empty">No nodes.</div>
    {{ end }}
  </section>

  <section class="section">
    <div class="section-head"><h2>Active Runs</h2></div>
    {{ if .ActiveRunIDs }}
    <div class="chips">
      {{ range .ActiveRunIDs }}<span class="pill active mono">{{ . }}</span>{{ end }}
    </div>
    {{ else }}
    <div class="empty">No active child runs.</div>
    {{ end }}
  </section>

  <section class="section">
    <div class="section-head">
      <h2>Artifacts</h2>
      <a class="mono" href="{{ .ArtifactsEndpoint }}">artifacts json</a>
    </div>
    {{ if .Artifacts }}
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Artifact</th>
            <th>Name</th>
            <th>Kind</th>
            <th>Node</th>
            <th>Run</th>
            <th>Media</th>
            <th>Size</th>
            <th>Created</th>
            <th>Digest</th>
          </tr>
        </thead>
        <tbody>
          {{ range .Artifacts }}
          <tr>
            <td class="mono"><a href="{{ .Endpoint }}">{{ .ArtifactID }}</a></td>
            <td>{{ .Name }}</td>
            <td>{{ .Kind }}</td>
            <td class="mono">{{ .NodeID }}</td>
            <td class="mono">{{ .RunID }}</td>
            <td>{{ .MediaType }}</td>
            <td>{{ .Size }}</td>
            <td>{{ .CreatedAt }}</td>
            <td class="mono">{{ .Digest }}</td>
          </tr>
          {{ end }}
        </tbody>
      </table>
    </div>
    {{ else }}
    <div class="empty">No artifacts.</div>
    {{ end }}
  </section>

  <section class="section">
    <div class="section-head">
      <h2>Debug Traces</h2>
      <a class="mono" href="{{ .DebugEndpoint }}">debug json</a>
    </div>
    {{ if .DebugTraces }}
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Seq</th>
            <th>Type</th>
            <th>Node</th>
            <th>Run</th>
            <th>Transition</th>
            <th>Capability</th>
            <th>Input</th>
            <th>Conditions</th>
          </tr>
        </thead>
        <tbody>
          {{ range .DebugTraces }}
          <tr>
            <td class="mono">{{ .Sequence }}</td>
            <td>{{ .EventType }}</td>
            <td class="mono">{{ .NodeID }}</td>
            <td class="mono">{{ .RunID }}</td>
            <td>{{ .Transition }}</td>
            <td>{{ .Capability }}</td>
            <td>{{ .InputResolution }}</td>
            <td>{{ .Conditions }}</td>
          </tr>
          {{ end }}
        </tbody>
      </table>
    </div>
    {{ else }}
    <div class="empty">No debug traces.</div>
    {{ end }}
  </section>

  <section class="section">
    <div class="section-head">
      <h2>Event Timeline</h2>
      <a class="mono" href="{{ .EventsEndpoint }}">events json</a>
    </div>
    {{ if .Events }}
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Seq</th>
            <th>Type</th>
            <th>Node</th>
            <th>Run</th>
            <th>Time</th>
            <th>Source</th>
            <th>Payload</th>
          </tr>
        </thead>
        <tbody>
          {{ range .Events }}
          <tr>
            <td class="mono">{{ .Sequence }}</td>
            <td>{{ .EventType }}</td>
            <td class="mono">{{ .NodeID }}</td>
            <td class="mono">{{ .RunID }}</td>
            <td>{{ .Timestamp }}</td>
            <td>{{ .Source }}</td>
            <td><pre>{{ .Payload }}</pre></td>
          </tr>
          {{ end }}
        </tbody>
      </table>
    </div>
    {{ else }}
    <div class="empty">No events.</div>
    {{ end }}
  </section>

  <section class="section">
    <div class="section-head"><h2>Audit Log</h2></div>
    {{ if .Audits }}
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Action</th>
            <th>Actor</th>
            <th>Node</th>
            <th>Run</th>
            <th>Idempotency</th>
            <th>Created</th>
            <th>Payload</th>
          </tr>
        </thead>
        <tbody>
          {{ range .Audits }}
          <tr>
            <td>{{ .Action }}</td>
            <td class="mono">{{ .ActorID }}</td>
            <td class="mono">{{ .NodeID }}</td>
            <td class="mono">{{ .RunID }}</td>
            <td class="mono">{{ .IdempotencyKey }}</td>
            <td>{{ .CreatedAt }}</td>
            <td><pre>{{ .Payload }}</pre></td>
          </tr>
          {{ end }}
        </tbody>
      </table>
    </div>
    {{ else }}
    <div class="empty">No audit records.</div>
    {{ end }}
  </section>
</main>
<script>
(() => {
  const root = document.body.dataset;
  const actorInput = document.getElementById("actor-id");
  const reasonInput = document.getElementById("signal-reason");
  const status = document.getElementById("action-status");

  function actorID() {
    const value = actorInput.value.trim();
    if (!value) {
      throw new Error("actor_id is required");
    }
    return value;
  }

  function commandKey(kind, value, nodeID) {
    return ["plan-console", kind, value, nodeID, crypto.randomUUID()].filter(Boolean).join(":");
  }

  async function postJSON(endpoint, payload) {
    const response = await fetch(endpoint, {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify(payload),
    });
    if (!response.ok) {
      throw new Error(await response.text());
    }
  }

  function scopedPayload() {
    const payload = {
      actor_id: actorID(),
    };
    if (root.projectId) {
      payload.project_id = root.projectId;
    }
    return payload;
  }

  document.addEventListener("click", async (event) => {
    const button = event.target.closest("button[data-control],button[data-signal]");
    if (!button) {
      return;
    }

    button.disabled = true;
    status.textContent = "";
    try {
      if (button.dataset.control) {
        const payload = scopedPayload();
        payload.operation = button.dataset.control;
        payload.idempotency_key = commandKey("control", payload.operation, "");
        await postJSON(root.controlEndpoint, payload);
      } else {
        const payload = scopedPayload();
        payload.type = button.dataset.signal;
        payload.idempotency_key = commandKey("signal", payload.type, button.dataset.nodeId || "");
        payload.payload = {};
        if (button.dataset.nodeId) {
          payload.payload[root.payloadNodeIdKey] = button.dataset.nodeId;
        }
        const reason = reasonInput.value.trim();
        if (reason) {
          payload.payload[root.payloadReasonKey] = reason;
        }
        await postJSON(root.signalEndpoint, payload);
      }
      status.textContent = "accepted";
    } catch (error) {
      status.textContent = error.message;
    } finally {
      button.disabled = false;
    }
  });
})();
</script>
</body>
</html>
`
)
