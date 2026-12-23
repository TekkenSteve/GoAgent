#!/bin/sh
set -eu

NAMESPACE=${DEFAULT_NAMESPACE:-default}
TEMPORAL_ADDRESS=${TEMPORAL_ADDRESS:-temporal:7233}
# Search attributes used by GoAgent workflows (agentos/temporal/search_attributes.go).
# Temporal has no dynamic-config key to auto-register these; register them
# idempotently against cluster metadata on every stack start.
SEARCH_ATTRIBUTES="goagent.run_id:Keyword goagent.lifecycle_state:Keyword"
MAX_ATTEMPTS=${TEMPORAL_HEALTH_CHECK_MAX_ATTEMPTS:-30}
SLEEP_SECONDS=${TEMPORAL_HEALTH_CHECK_SLEEP_SECONDS:-5}

retry_until() {
  desc=$1
  shift
  attempt=1

  while :; do
    if "$@"; then
      return 0
    fi

    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
      echo "Timed out waiting for $desc after $MAX_ATTEMPTS attempts" >&2
      return 1
    fi

    echo "Waiting for $desc... (attempt $attempt/$MAX_ATTEMPTS)"
    attempt=$((attempt + 1))
    sleep "$SLEEP_SECONDS"
  done
}

ensure_namespace() {
  temporal operator namespace describe -n "$NAMESPACE" --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1 ||
    temporal operator namespace create -n "$NAMESPACE" --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1
}

SERVER_HOST=$(printf '%s' "$TEMPORAL_ADDRESS" | cut -d: -f1)
SERVER_PORT=$(printf '%s' "$TEMPORAL_ADDRESS" | cut -d: -f2)

retry_until "Temporal port ($TEMPORAL_ADDRESS)" nc -z -w 10 "$SERVER_HOST" "$SERVER_PORT"
retry_until "Temporal cluster health" temporal operator cluster health --address "$TEMPORAL_ADDRESS"
retry_until "Temporal namespace '$NAMESPACE'" ensure_namespace
echo "Namespace '$NAMESPACE' is ready"

echo "Registering GoAgent search attributes..."
for sa in $SEARCH_ATTRIBUTES; do
  NAME=${sa%%:*}
  TYPE=${sa##*:}

  if temporal operator search-attribute list --address "$TEMPORAL_ADDRESS" --namespace "$NAMESPACE" 2>/dev/null | grep -q "^$NAME[[:space:]]"; then
    echo "Search attribute '$NAME' already registered"
    continue
  fi

  temporal operator search-attribute create \
    --name "$NAME" \
    --type "$TYPE" \
    --address "$TEMPORAL_ADDRESS" \
    --namespace "$NAMESPACE" >/dev/null 2>&1
  echo "Search attribute '$NAME' ($TYPE) registered"
done

# Nexus endpoint routing Nexus callers to the AgentOS run bridge
# (agentos/temporal/nexus_run.go).
NEXUS_ENDPOINT_NAME=${AGENTFW_TEMPORAL_NEXUS_ENDPOINT:-agentos}
NEXUS_TASK_QUEUE=${AGENTFW_TEMPORAL_NEXUS_TASK_QUEUE:-agentos-nexus}

if temporal operator nexus endpoint get --name "$NEXUS_ENDPOINT_NAME" --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1; then
  echo "Nexus endpoint '$NEXUS_ENDPOINT_NAME' already exists"
else
  temporal operator nexus endpoint create \
    --name "$NEXUS_ENDPOINT_NAME" \
    --target-namespace "$NAMESPACE" \
    --target-task-queue "$NEXUS_TASK_QUEUE" \
    --description "AgentOS run-control bridge. Service 'AgentOS' with operations: run (async, completes at terminal run state), run.signal, run.control, run.status." \
    --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1
  echo "Nexus endpoint '$NEXUS_ENDPOINT_NAME' created targeting task queue '$NEXUS_TASK_QUEUE'"
fi
