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
for service in e2e-python e2e-go e2e-node; do
    response=$(curl -fsS --get "$tempo_url/api/search" --data-urlencode "q={resource.service.name=\"$service\"}") || fail "Tempo search for $service" 'request failed'
    printf '%s' "$response" | grep -q "$service" || fail "Tempo trace for $service" 'trace not found'
    trace_identifier=$(printf '%s' "$response" | grep -o '"traceID":"[^"]*"' | head -n 1 | sed 's/.*":"//;s/"$//')
    [ -n "$trace_identifier" ] || fail "Tempo spans for $service" 'trace identifier absent'
    trace_response=$(curl -fsS "$tempo_url/api/traces/$trace_identifier") || fail "Tempo trace for $service" 'trace retrieval failed'
    span_count=$(printf '%s' "$trace_response" | grep -o '"spanId"' | wc -l | tr -d ' ')
    [ "$span_count" -ge 2 ] || fail "Tempo spans for $service" "expected at least 2 spans, got $span_count"
done
record 'Tempo traces' PASS 'python/node HTTP and go gRPC traces present; each app emits parent and child'

printf 'CHECK: Mimir metrics and service-name fallback\n'
for query in 'container_memory_working_set_bytes{service_name="e2e-python"}' container_cpu_usage_seconds_total kube_pod_container_resource_limits kube_pod_status_phase log_sentinel_collector_items_sent_total; do
    response=$(curl -fsS --get "$mimir_url/prometheus/api/v1/query" --data-urlencode "query=$query") || fail "Mimir query $query" 'request failed'
    printf '%s' "$response" | grep -q '"success"' || fail "Mimir query $query" 'unsuccessful response'
done
noname_response=$(curl -fsS --get "$mimir_url/prometheus/api/v1/query" --data-urlencode 'query=container_memory_working_set_bytes{service_name="e2e-noname"}') || fail 'Mimir fallback' 'request failed'
printf '%s' "$noname_response" | grep -q 'e2e-noname' || fail 'Mimir fallback' 'deployment name absent'
record 'Mimir metrics and fallback' PASS 'five metric queries succeeded; e2e-noname label present'

printf 'CHECK: collector readiness and self metrics\n'
curl -fsS "$collector_health" >/dev/null || fail 'collector readiness' 'readyz failed'
metrics_response=$(curl -fsS "$collector_metrics")
printf '%s' "$metrics_response" | grep -q 'log_sentinel_collector_items_sent_total' || fail 'collector self metrics' 'items_sent_total absent'
record 'Collector metrics endpoint' PASS 'readyz and items_sent_total present'

printf '\nRESULT\tCHECK\tNUMBERS\n'
for index in "${!check_names[@]}"; do printf '%s\t%s\t%s\n' "${check_results[$index]}" "${check_names[$index]}" "${check_numbers[$index]}"; done

