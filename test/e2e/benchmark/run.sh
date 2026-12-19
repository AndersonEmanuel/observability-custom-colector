#!/usr/bin/env bash
set -eu

cluster_name=log-sentinel-e2e
root_directory=$(cd "$(dirname "$0")/../../.." && pwd)
benchmark_directory=$root_directory/test/e2e/benchmark
output_directory=${OUTPUT_DIRECTORY:-$benchmark_directory/results}
mkdir -p "$output_directory"
csv_file=$output_directory/benchmark.csv
markdown_file=$output_directory/benchmark.md
rates=${RATES:-"200 1000 5000"}
duration=${DURATION_SECONDS:-120}
outage_duration=${OUTAGE_SECONDS:-90}
printf 'tool,rate,phase,cpu_millicores,memory_bytes,delivered_per_second,lost_sequence_numbers\n' > "$csv_file"

kubectl port-forward -n monitoring svc/loki 13100:3100 > "$benchmark_directory/loki-port-forward.log" 2>&1 &
port_forward_pid=$!
trap 'kill "$port_forward_pid" 2>/dev/null || true' EXIT
deadline=$((SECONDS + 120))
until curl -fsS http://127.0.0.1:13100/ready >/dev/null 2>&1; do
    [ "$SECONDS" -lt "$deadline" ] || { echo "Loki port-forward did not become ready" >&2; exit 1; }
    sleep 2
done
docker build -t log-sentinel-benchmark-generator "$benchmark_directory/log-generator"
kind load docker-image log-sentinel-benchmark-generator --name "$cluster_name"
kind load docker-image grafana/alloy:v1.23.0 --name "$cluster_name"
kubectl apply -f "$benchmark_directory/manifests.yaml"
kubectl -n apps rollout status deployment/benchmark-generator --timeout=300s
kubectl -n apps rollout status deployment/alloy-benchmark --timeout=300s

# Prints the sample values (instant query) or the log lines (range query) of a Loki response.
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

tool_selector() {
    local tool=$1 pod=$2
    if [ "$tool" = collector ]; then
        printf '{service_name="benchmark-generator",delivery_tool="",pod="%s"}' "$pod"
    else
        printf '{delivery_tool="alloy",pod="%s"}' "$pod"
    fi
}

generator_pods() {
    kubectl -n apps get pod -l app=benchmark-generator \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
}

top_for_tool() {
    local tool=$1 pod top cpu memory
    if [ "$tool" = collector ]; then
        pod=$(kubectl -n log-sentinel-collector get pod -l app.kubernetes.io/component=collector \
            -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
        top=$(kubectl top pod "$pod" -n log-sentinel-collector --no-headers 2>/dev/null || true)
    else
        pod=$(kubectl -n apps get pod -l app=alloy-benchmark -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
        top=$(kubectl top pod "$pod" -n apps --no-headers 2>/dev/null || true)
    fi
    cpu=$(printf '%s' "$top" | awk '{print $2}' | sed 's/m//' | awk 'NF {print $1+0; exit}')
    memory=$(printf '%s' "$top" | awk '{print $3}' | sed 's/Mi//' | awk 'NF {print ($1+0)*1048576; exit}')
    if [ -n "${cpu:-}" ] && [ -n "${memory:-}" ]; then
        printf '%s,%s' "$cpu" "$memory"
    else
        echo "$tool resource measurement unavailable" >&2
        printf 'NA,NA'
    fi
}

measure_tool() {
    local tool=$1 start=$2 end=$3 window=$4 pod selector response value minimum maximum
    local delivered=0 span=0
    local pods
    pods=$(generator_pods) || { measure_reason="$tool generator pod listing failed"; return 1; }
    [ -n "$pods" ] || { measure_reason="$tool has no generator pods"; return 1; }
    while IFS= read -r pod; do
        [ -n "$pod" ] || continue
        selector=$(tool_selector "$tool" "$pod")
        response=$(curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query \
            --data-urlencode "query=sum by (pod) (count_over_time($selector[${window}s]))" \
            --data-urlencode "time=${end}000000000") || {
            measure_reason="$tool delivered-lines metric query failed for pod $pod"; return 1;
        }
        value=$(printf '%s' "$response" | json_values value | \
            awk 'NF {sum += $1; seen=1} END {if (!seen) exit 1; print sum+0}') || {
            measure_reason="$tool delivered-lines metric was absent for pod $pod"; return 1;
        }
        delivered=$(awk -v total="$delivered" -v value="$value" 'BEGIN {print total + value}')

        response=$(curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query \
            --data-urlencode "query=$selector" --data-urlencode "start=${start}000000000" \
            --data-urlencode "end=${end}999999999" --data-urlencode direction=forward \
            --data-urlencode limit=1) || {
            measure_reason="$tool lowest-sequence query failed for pod $pod"; return 1;
        }
        minimum=$(printf '%s' "$response" | json_values values | \
            sed -n 's/.*sequence=\([0-9][0-9]*\).*/\1/p' | head -n 1)
        [ -n "$minimum" ] || { measure_reason="$tool has no lowest sequence for pod $pod"; return 1; }

        response=$(curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query \
            --data-urlencode "query=$selector" --data-urlencode "start=${start}000000000" \
            --data-urlencode "end=${end}999999999" --data-urlencode direction=backward \
            --data-urlencode limit=1) || {
            measure_reason="$tool highest-sequence query failed for pod $pod"; return 1;
        }
        maximum=$(printf '%s' "$response" | json_values values | \
            sed -n 's/.*sequence=\([0-9][0-9]*\).*/\1/p' | head -n 1)
        [ -n "$maximum" ] || { measure_reason="$tool has no highest sequence for pod $pod"; return 1; }
        span=$(awk -v total="$span" -v minimum="$minimum" -v maximum="$maximum" \
            'BEGIN {print total + maximum - minimum + 1}')
    done <<< "$pods"
    MEASURE_DELIVERED_PER_SECOND=$(awk -v delivered="$delivered" -v window="$window" 'BEGIN {printf "%.3f", delivered/window}')
    MEASURE_LOST=$(awk -v span="$span" -v delivered="$delivered" 'BEGIN {print span-delivered}')
}

for rate in $rates; do
    kubectl -n apps set env deployment/benchmark-generator "LINES_PER_SECOND=$rate"
    kubectl -n apps rollout status deployment/benchmark-generator --timeout=300s
    start_epoch=$(date +%s)
    end_epoch=$((start_epoch + duration))
    while [ "$(date +%s)" -lt "$end_epoch" ]; do
        for tool in collector alloy; do
            resource=$(top_for_tool "$tool")
            printf '%s,%s,steady-sample,%s,NA,NA,NA\n' "$tool" "$rate" "$resource" >> "$csv_file"
        done
        sleep 10
    done
    for tool in collector alloy; do
        resource=$(top_for_tool "$tool")
        if measure_tool "$tool" "$start_epoch" "$end_epoch" "$duration"; then
            printf '%s,%s,steady,%s,%s,%s,%s\n' "$tool" "$rate" "${resource%%,*}" "${resource#*,}" \
                "$MEASURE_DELIVERED_PER_SECOND" "$MEASURE_LOST" >> "$csv_file"
        else
            echo "steady $tool rate $rate: $measure_reason" >&2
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
    # Both tools retry for minutes: let the retried batches land before counting the gaps.
    sleep "${SETTLE_SECONDS:-90}"
    for tool in collector alloy; do
        if measure_tool "$tool" "$outage_start" "$outage_end" "$outage_duration"; then
            printf '%s,%s,outage,NA,NA,NA,%s\n' "$tool" "$rate" "$MEASURE_LOST" >> "$csv_file"
        else
            echo "outage $tool rate $rate: $measure_reason" >&2
            printf '%s,%s,outage,NA,NA,NA,NA\n' "$tool" "$rate" >> "$csv_file"
        fi
    done
done

{
    printf '| Tool | Rate | Phase | CPU (mCPU) | Memory (bytes) | Delivered/s | Lost sequences |\n'
    printf '|---|---:|---|---:|---:|---:|---:|\n'
    awk -F, 'NR > 1 {printf "| %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7}' "$csv_file"
} > "$markdown_file"
[ -s "$csv_file" ] && [ -s "$markdown_file" ] || { echo 'benchmark result files are empty' >&2; exit 1; }
printf 'PASS\tbenchmark artifacts\t%s and %s\n' "$csv_file" "$markdown_file"

