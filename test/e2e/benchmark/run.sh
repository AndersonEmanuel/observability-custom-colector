#!/usr/bin/env bash
set -euo pipefail

cluster_name=log-sentinel-e2e
root_directory=$(cd "$(dirname "$0")/../../.." && pwd)
benchmark_directory=$root_directory/test/e2e/benchmark
output_directory=${OUTPUT_DIRECTORY:-$benchmark_directory/results}
mkdir -p "$output_directory"
csv_file=$output_directory/benchmark.csv
markdown_file=$output_directory/benchmark.md
rates=${RATES:-"200 1000"}
duration=${DURATION_SECONDS:-120}
outage_duration=${OUTAGE_SECONDS:-90}
# The kubelet rotates a container log at 10 MiB by default (kind too): a larger burst is rotated away
# before an API reader, the collector or Alloy, can open it, and would measure the rotation.
bursts=${BURSTS:-"10000 25000 50000 75000"}
burst_timeout=${BURST_TIMEOUT_SECONDS:-600}
logs_only=${BENCHMARK_LOGS_ONLY:-1}
loki_tenant=${LOKI_TENANT:-alloy-benchmark}
printf 'tool,rate,phase,cpu_millicores,memory_bytes,delivered_per_second,lost_sequence_numbers\n' > "$csv_file"
burst_file=$output_directory/burst.csv
printf 'tool,lines,seconds_to_deliver,delivered,lines_per_second\n' > "$burst_file"

port_forward_pid=''
cleanup() {
    [ -z "$port_forward_pid" ] || kill "$port_forward_pid" 2>/dev/null || true
    # An interrupted outage must not leave the Loki Service pointing at no pod.
    kubectl patch svc loki -n monitoring --type=merge -p '{"spec":{"selector":{"app":"loki"}}}' >/dev/null 2>&1 || true
}
trap cleanup EXIT
kubectl port-forward -n monitoring svc/loki 13100:3100 >"$benchmark_directory/loki-port-forward.log" 2>&1 &
port_forward_pid=$!
deadline=$((SECONDS + 120))
until curl -fsS http://127.0.0.1:13100/ready >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || { echo "Loki port-forward did not become ready" >&2; exit 1; }
    sleep 2
done

docker build -t log-sentinel-benchmark-generator "$benchmark_directory/log-generator"
kind load docker-image log-sentinel-benchmark-generator --name "$cluster_name"
kind load docker-image grafana/alloy:v1.23.0 --name "$cluster_name"
kubectl apply -f "$benchmark_directory/manifests.yaml"
kubectl -n log-sentinel-collector set env deployment/log-sentinel-collector \
    COLLECTOR_EXPORT_TENANT="$loki_tenant"

if [ "$logs_only" = 1 ]; then
    kubectl -n log-sentinel-collector set env deployment/log-sentinel-collector \
        COLLECTOR_METRICS_ENABLED=false COLLECTOR_TRACES_ENABLED=false \
        COLLECTOR_METRICS_EXPORT_URL- COLLECTOR_TRACES_EXPORT_URL- \
        COLLECTOR_TRACES_NAMESPACES- COLLECTOR_TRACES_PORT- \
        COLLECTOR_TRACES_GRPC_PORT- COLLECTOR_TRACES_SAMPLING_PERCENT-
    # The base e2e leaves Tempo, Mimir and the trace applications running: stop them so both
    # tools read only the benchmark generator and the kind host keeps memory for the measurement.
    kubectl -n monitoring scale deployment/tempo deployment/mimir --replicas=0
    kubectl -n apps scale deployment/e2e-python deployment/e2e-go deployment/e2e-node \
        deployment/e2e-noname --replicas=0
fi
kubectl -n log-sentinel-collector rollout status deployment/log-sentinel-collector --timeout=300s
kubectl -n apps rollout status deployment/benchmark-generator --timeout=300s
kubectl -n apps rollout status deployment/alloy-benchmark --timeout=300s

json_values() {
    "${PYTHON:-python}" -I -c '
import json, sys
kind = sys.argv[1]
for result in json.load(sys.stdin).get("data", {}).get("result", []):
    if kind == "value" and len(result.get("value", [])) > 1:
        print(result["value"][1])
    for entry in result.get("values", []) if kind == "values" else []:
        print(entry[1])
' "$1"
}

loki_query() {
    curl -fsS -H "X-Scope-OrgID: $loki_tenant" --get "http://127.0.0.1:13100/loki/api/v1/$1" "${@:2}"
}

tool_selector() {
    local tool=$1 pod=$2
    if [ "$tool" = collector ]; then
        printf '{service_name="benchmark-generator",k8s_pod_name="%s"}' "$pod"
    else
        printf '{delivery_tool="alloy",instance="apps/%s:generator"}' "$pod"
    fi
}

generator_pods() {
    kubectl -n apps get pod -l app=benchmark-generator \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
}

top_for_tool() {
    local tool=$1 pod='' top='' cpu='' memory='' reason='pod not found'
    local label namespace deadline=$((SECONDS + 120))
    if [ "$tool" = collector ]; then
        label='app.kubernetes.io/component=collector'
        namespace=log-sentinel-collector
    else
        label='app=alloy-benchmark'
        namespace=apps
    fi
    while [ "$SECONDS" -lt "$deadline" ]; do
        pod=$(kubectl -n "$namespace" get pod -l "$label" \
            -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null | head -n 1 || true)
        if [ -n "$pod" ]; then
            top=$(kubectl top pod "$pod" -n "$namespace" --no-headers 2>/dev/null || true)
            if [ -n "$top" ]; then
                cpu=$(printf '%s\n' "$top" | awk '
                    function cpu_millicores(value) {
                        if (value ~ /m$/) { sub(/m$/, "", value); return value + 0 }
                        return (value + 0) * 1000
                    }
                    { print cpu_millicores($2); exit }')
                memory=$(printf '%s\n' "$top" | awk '
                    function bytes(value, number, unit) {
                        if (value ~ /Ki$/) { sub(/Ki$/, "", value); return value * 1024 }
                        if (value ~ /Mi$/) { sub(/Mi$/, "", value); return value * 1048576 }
                        if (value ~ /Gi$/) { sub(/Gi$/, "", value); return value * 1073741824 }
                        if (value ~ /Ti$/) { sub(/Ti$/, "", value); return value * 1099511627776 }
                        if (value ~ /k$/) { sub(/k$/, "", value); return value * 1000 }
                        if (value ~ /M$/) { sub(/M$/, "", value); return value * 1000000 }
                        if (value ~ /G$/) { sub(/G$/, "", value); return value * 1000000000 }
                        return value + 0
                    }
                    { print bytes($3); exit }')
                if [ -n "$cpu" ] && [ -n "$memory" ]; then
                    printf '%s,%s' "$cpu" "$memory"
                    return
                fi
                reason='kubectl top returned an unparsable CPU or memory value'
            else
                reason='kubectl top has no sample yet; metrics-server may still be scraping'
            fi
        else
            reason="no pod matched $label"
        fi
        sleep 5
    done
    printf '%s resource measurement unavailable after 120s: %s\n' "$tool" "$reason" >&2
    printf 'NA,NA'
}

measure_tool() {
    local tool=$1 start=$2 end=$3 window=$4 pod selector response value minimum maximum
    local delivered=0 span=0 pods
    measure_reason=''
    pods=$(generator_pods) || { measure_reason="$tool generator pod listing failed"; return 1; }
    [ -n "$pods" ] || { measure_reason="$tool has no generator pods"; return 1; }
    while IFS= read -r pod; do
        [ -n "$pod" ] || continue
        selector=$(tool_selector "$tool" "$pod")
        response=$(loki_query query \
            --data-urlencode "query=sum(count_over_time($selector[${window}s]))" \
            --data-urlencode "time=${end}000000000") || {
            measure_reason="$tool delivered-lines metric query failed"; return 1;
        }
        value=$(printf '%s' "$response" | json_values value | \
            awk 'NF {sum += $1; seen=1} END {if (!seen) exit 1; print sum+0}') || {
            measure_reason="$tool delivered-lines metric was absent"; return 1;
        }
        delivered=$(awk -v total="$delivered" -v value="$value" 'BEGIN {print total + value}')

        response=$(loki_query query_range \
            --data-urlencode "query=$selector" --data-urlencode "start=${start}000000000" \
            --data-urlencode "end=${end}999999999" --data-urlencode direction=forward \
            --data-urlencode limit=1) || {
            measure_reason="$tool lowest-sequence query failed"; return 1;
        }
        minimum=$(printf '%s' "$response" | json_values values | \
            sed -n 's/.*sequence=\([0-9][0-9]*\).*/\1/p' | head -n 1)
        [ -n "$minimum" ] || { measure_reason="$tool has no lowest sequence"; return 1; }

        response=$(loki_query query_range \
            --data-urlencode "query=$selector" --data-urlencode "start=${start}000000000" \
            --data-urlencode "end=${end}999999999" --data-urlencode direction=backward \
            --data-urlencode limit=1) || {
            measure_reason="$tool highest-sequence query failed"; return 1;
        }
        maximum=$(printf '%s' "$response" | json_values values | \
            sed -n 's/.*sequence=\([0-9][0-9]*\).*/\1/p' | head -n 1)
        [ -n "$maximum" ] || { measure_reason="$tool has no highest sequence"; return 1; }
        span=$(awk -v total="$span" -v minimum="$minimum" -v maximum="$maximum" \
            'BEGIN {print total + maximum - minimum + 1}')
    done <<< "$pods"
    MEASURE_DELIVERED_PER_SECOND=$(awk -v delivered="$delivered" -v window="$window" 'BEGIN {printf "%.3f", delivered/window}')
    MEASURE_LOST=$(awk -v span="$span" -v delivered="$delivered" 'BEGIN {print span-delivered}')
}

declare -A last_count=()
failures=()
record_failure() { failures+=("$1"); }

for rate in $rates; do
    kubectl -n apps set env deployment/benchmark-generator "LINES_PER_SECOND=$rate"
    kubectl -n apps rollout status deployment/benchmark-generator --timeout=300s
    start_epoch=$(date +%s)
    end_epoch=$((start_epoch + duration))
    while [ "$(date +%s)" -lt "$end_epoch" ]; do
        for tool in collector alloy; do
            resource=$(top_for_tool "$tool")
            printf '%s,%s,steady-sample,%s,%s,NA,NA\n' "$tool" "$rate" \
                "${resource%%,*}" "${resource#*,}" >> "$csv_file"
            if [ "${resource%%,*}" = NA ] || [ "${resource#*,}" = NA ]; then
                record_failure "steady-sample $tool rate $rate: resource measurement unavailable"
            fi
        done
        sleep 10
    done
    for tool in collector alloy; do
        resource=$(top_for_tool "$tool")
        if [ "${resource%%,*}" = NA ] || [ "${resource#*,}" = NA ]; then
            record_failure "steady $tool rate $rate: resource measurement unavailable"
        fi
        if measure_tool "$tool" "$start_epoch" "$end_epoch" "$duration"; then
            printf '%s,%s,steady,%s,%s,%s,%s\n' "$tool" "$rate" "${resource%%,*}" "${resource#*,}" \
                "$MEASURE_DELIVERED_PER_SECOND" "$MEASURE_LOST" >> "$csv_file"
        else
            echo "steady $tool rate $rate: $measure_reason" >&2
            record_failure "steady $tool rate $rate: $measure_reason"
            printf '%s,%s,steady,%s,%s,NA,NA\n' "$tool" "$rate" "${resource%%,*}" "${resource#*,}" >> "$csv_file"
        fi
    done

    outage_start=$(date +%s)
    kubectl patch svc loki -n monitoring --type=merge -p '{"spec":{"selector":{"app":"loki-outage"}}}'
    sleep "$outage_duration"
    outage_end=$((outage_start + outage_duration))
    kubectl patch svc loki -n monitoring --type=merge -p '{"spec":{"selector":{"app":"loki"}}}'
    recovery_deadline=$((SECONDS + 120))
    while [ "$SECONDS" -lt "$recovery_deadline" ]; do
        if curl -fsS http://127.0.0.1:13100/ready >/dev/null 2>&1; then break; fi
        sleep 5
    done
    sleep "${SETTLE_SECONDS:-90}"
    for tool in collector alloy; do
        if measure_tool "$tool" "$outage_start" "$outage_end" "$outage_duration"; then
            printf '%s,%s,outage,NA,NA,NA,%s\n' "$tool" "$rate" "$MEASURE_LOST" >> "$csv_file"
        else
            echo "outage $tool rate $rate: $measure_reason" >&2
            record_failure "outage $tool rate $rate: $measure_reason"
            printf '%s,%s,outage,NA,NA,NA,NA\n' "$tool" "$rate" >> "$csv_file"
        fi
    done
done

# Bursts: the generator writes a fixed number of lines as fast as it can, then stays idle. The time
# to deliver is from the start of the generator container until the last line is in Loki for each
# tool, so it includes reading, processing, batching, retries and Loki's ingestion.
if [ -n "$bursts" ]; then
    # The default Loki limits (4 MB/s per tenant) would measure Loki, not the tools.
    kubectl -n monitoring get configmap loki-config -o yaml | grep -q ingestion_rate_mb || {
        kubectl -n monitoring get configmap loki-config -o json | "${PYTHON:-python}" -I -c '
import json, sys
config = json.load(sys.stdin)
key = next(iter(config["data"]))
config["data"][key] = config["data"][key].replace("limits_config:\n",
    "limits_config:\n  ingestion_rate_mb: 256\n  ingestion_burst_size_mb: 512\n"
    "  per_stream_rate_limit: 256MB\n  per_stream_rate_limit_burst: 512MB\n", 1)
json.dump(config, sys.stdout)' | kubectl apply -f -
        kubectl -n monitoring rollout restart deployment/loki
        kubectl -n monitoring rollout status deployment/loki --timeout=300s
        kill "$port_forward_pid" 2>/dev/null || true
        kubectl port-forward -n monitoring svc/loki 13100:3100 >"$benchmark_directory/loki-port-forward.log" 2>&1 &
        port_forward_pid=$!
        until curl -fsS http://127.0.0.1:13100/ready >/dev/null 2>&1; do sleep 2; done
    }
fi
for lines in $bursts; do
    kubectl -n apps set env deployment/benchmark-generator "BURST_LINES=$lines"
    kubectl -n apps rollout status deployment/benchmark-generator --timeout=300s
    pod=$(kubectl -n apps get pod -l app=benchmark-generator --field-selector=status.phase=Running \
        -o jsonpath='{range .items[*]}{.metadata.deletionTimestamp}{" "}{.metadata.name}{"\n"}{end}' | awk 'NF == 1 {print $1}' | head -n 1)
    started=$(kubectl -n apps get pod "$pod" -o jsonpath='{.status.containerStatuses[0].state.running.startedAt}')
    started_epoch=$(date -d "$started" +%s)
    declare -A done_at=()
    deadline=$((started_epoch + burst_timeout))
    while [ "${#done_at[@]}" -lt 2 ] && [ "$(date +%s)" -lt "$deadline" ]; do
        for tool in collector alloy; do
            [ -z "${done_at[$tool]:-}" ] || continue
            selector=$(tool_selector "$tool" "$pod")
            count=$(loki_query query --data-urlencode "query=sum(count_over_time($selector[30m]))" 2>/dev/null |
                json_values value | awk 'NF {print $1+0; exit}')
            if [ "${count:-0}" -ge "$lines" ]; then
                done_at[$tool]=$(date +%s.%N)
            fi
            last_count[$tool]=${count:-0}
        done
        sleep 1
    done
    for tool in collector alloy; do
        if [ -n "${done_at[$tool]:-}" ]; then
            awk -v tool="$tool" -v lines="$lines" -v done="${done_at[$tool]}" -v start="$started_epoch" \
                'BEGIN {seconds = done - start; printf "%s,%s,%.1f,%s,%.0f\n", tool, lines, seconds, lines, lines / seconds}' >> "$burst_file"
        else
            printf '%s,%s,timeout,%s,NA\n' "$tool" "$lines" "${last_count[$tool]:-0}" >> "$burst_file"
            record_failure "burst $tool $lines lines: not delivered within ${burst_timeout}s"
        fi
    done
    unset done_at
done
kubectl -n apps set env deployment/benchmark-generator BURST_LINES- >/dev/null 2>&1 || true
{
    printf '| Tool | Rate | Phase | CPU (mCPU) | Memory (bytes) | Delivered/s | Lost sequences |\n'
    printf '|---|---:|---|---:|---:|---:|---:|\n'
    awk -F, 'NR > 1 {printf "| %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7}' "$csv_file"
} > "$markdown_file"
{
    printf '\n| Tool | Lines | Seconds to deliver | Lines/s |\n|---|---:|---:|---:|\n'
    awk -F, 'NR > 1 {printf "| %s | %s | %s | %s |\n", $1,$2,$3,$5}' "$burst_file"
} >> "$markdown_file"
[ -s "$csv_file" ] && [ -s "$markdown_file" ] || { echo 'benchmark result files are empty' >&2; exit 1; }
awk -F, 'NR == 1 {next} NF != 7 {printf "benchmark CSV row %d has %d columns\n", NR, NF > "/dev/stderr"; bad=1} END {exit bad}' "$csv_file"
if [ "${#failures[@]}" -ne 0 ]; then
    printf 'FAIL\tbenchmark measurements\n' >&2
    printf 'FAIL\t%s\n' "${failures[@]}" >&2
    exit 1
fi
printf 'PASS\tbenchmark artifacts\t%s and %s\n' "$csv_file" "$markdown_file"
