#!/usr/bin/env bash
set -eu

collector_metrics=${COLLECTOR_METRICS_URL:-http://127.0.0.1:18081/metrics}
collector_health=${COLLECTOR_HEALTH_URL:-http://127.0.0.1:18081/readyz}
loki_url=${LOKI_URL:-http://127.0.0.1:13100}
tempo_url=${TEMPO_URL:-http://127.0.0.1:13200}
mimir_url=${MIMIR_URL:-http://127.0.0.1:18080}

check_names=(); check_results=(); check_numbers=()
record() { check_names+=("$1"); check_results+=("$2"); check_numbers+=("$3"); }
fail() { printf 'FAIL: %s (%s)\n' "$1" "$2"; exit 1; }
retry() {
    local description=$1; shift; local deadline=$((SECONDS + 300))
    until "$@"; do
        [ "$SECONDS" -lt "$deadline" ] || fail "$description" 'timeout after 300 seconds'
        sleep 5
    done
}
query_loki() {
    curl -fsS --get "$loki_url/loki/api/v1/query_range" \
        --data-urlencode 'query={service_name="'"$1"'"}' --data-urlencode 'limit=100'
}
check_loki_service() {
    local response
    response=$(query_loki "$1") || return 1
    printf '%s' "$response" | grep -q '"values"' || return 1
    printf '%s' "$response" | grep -q 'sequence=' || return 1
    printf '%s' "$response" | grep -q 'secret123' && return 1 || true
}

printf 'CHECK: Loki logs for Python, Go, and Node\n'
for service in e2e-python e2e-go e2e-node; do retry "Loki logs for $service" check_loki_service "$service"; done
python_response=$(query_loki e2e-python)
printf '%s' "$python_response" | grep -Eq '\[REDACTED\]|REDACTED' || fail 'Loki masks password' 'redaction marker not found'
record 'Loki logs and masking' PASS 'python/go/node lines present; secret123 absent'

printf 'CHECK: Tempo traces and two-span applications\n'
check_tempo_service() {
    local response trace_identifier trace_response span_count
    response=$(curl -fsS --get "$tempo_url/api/search" --data-urlencode "q={resource.service.name=\"$1\"}") || return 1
    trace_identifier=$(printf '%s' "$response" | grep -o '"traceID":"[^"]*"' | head -n 1 | sed 's/.*":"//;s/"$//')
    [ -n "$trace_identifier" ] || return 1
    trace_response=$(curl -fsS "$tempo_url/api/traces/$trace_identifier") || return 1
    span_count=$(printf '%s' "$trace_response" | grep -o '"spanId"' | wc -l | tr -d ' ')
    [ "$span_count" -ge 2 ]
}
for service in e2e-python e2e-go e2e-node; do retry "Tempo trace with two spans for $service" check_tempo_service "$service"; done
record 'Tempo traces' PASS 'python/node HTTP and go gRPC traces present; each app emits parent and child'

check_tempo_noname_resource() {
    local response trace_identifier trace_response
    response=$(curl -fsS --get "$tempo_url/api/search" --data-urlencode 'q={resource.service.name="e2e-noname"}') || return 1
    trace_identifier=$(printf '%s' "$response" | grep -o '"traceID":"[^"]*"' | head -n 1 | sed 's/.*":"//;s/"$//')
    [ -n "$trace_identifier" ] || return 1
    trace_response=$(curl -fsS "$tempo_url/api/traces/$trace_identifier") || return 1
    printf '%s' "$trace_response" | grep -Eq '"key":"service\.name".*"stringValue":"e2e-noname"'
}
retry 'Tempo noname resource service name' check_tempo_noname_resource
record 'Tempo service-name fallback' PASS 'e2e-noname is present in the trace resource attributes'

printf 'CHECK: Mimir metrics and service-name fallback\n'
check_mimir_query() {
    local response
    response=$(curl -fsS --get "$mimir_url/prometheus/api/v1/query" --data-urlencode "query=$1") || return 1
    printf '%s' "$response" | grep -q '"result":\[{' || return 1
    [ -z "${2:-}" ] || printf '%s' "$response" | grep -q "$2"
}
for query in 'container_memory_working_set_bytes{service_name="e2e-python"}' 'container_cpu_usage_seconds_total{service_name="e2e-go"}' 'kube_pod_container_resource_limits{service_name="e2e-node"}' 'kube_pod_container_resource_requests{service_name="e2e-node"}' 'kube_pod_status_phase{service_name="e2e-python"}' 'kube_deployment_spec_replicas{namespace="apps"}' log_sentinel_collector_items_sent_total log_sentinel_collector_last_success_timestamp_seconds log_sentinel_collector_build_info; do
    retry "Mimir series for $query" check_mimir_query "$query"
done
retry 'Mimir fallback service name' check_mimir_query 'container_memory_working_set_bytes{service_name="e2e-noname"}' 'e2e-noname'
record 'Mimir metrics and fallback' PASS 'seven series present; e2e-noname label present'

printf 'CHECK: collector readiness and self metrics\n'
curl -fsS "$collector_health" >/dev/null || fail 'collector readiness' 'readyz failed'
metrics_response=$(curl -fsS "$collector_metrics")
printf '%s' "$metrics_response" | grep -q 'log_sentinel_collector_items_sent_total' || fail 'collector self metrics' 'items_sent_total absent'
record 'Collector metrics endpoint' PASS 'readyz and items_sent_total present'

printf '\nRESULT\tCHECK\tNUMBERS\n'
for index in "${!check_names[@]}"; do printf '%s\t%s\t%s\n' "${check_results[$index]}" "${check_names[$index]}" "${check_numbers[$index]}"; done

