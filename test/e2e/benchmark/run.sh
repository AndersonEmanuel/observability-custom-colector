#!/usr/bin/env bash
set -eu
cluster_name=log-sentinel-e2e
root_directory=$(cd "$(dirname "$0")/../.." && pwd)
benchmark_directory=$root_directory/test/e2e/benchmark
output_directory=${OUTPUT_DIRECTORY:-$benchmark_directory/results}
mkdir -p "$output_directory"
csv_file=$output_directory/benchmark.csv
markdown_file=$output_directory/benchmark.md
rates=${RATES:-"200 1000 5000"}
duration=${DURATION_SECONDS:-60}
printf 'tool,rate,phase,cpu_millicores,memory_bytes,delivered_per_second,lost_sequence_numbers,apiserver_requests\n' > "$csv_file"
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
for rate in $rates; do
    kubectl -n apps set env deployment/benchmark-generator "LINES_PER_SECOND=$rate"
    kubectl -n apps rollout status deployment/benchmark-generator --timeout=300s
    start_epoch=$(date +%s)
    end_epoch=$((start_epoch + duration))
    while [ "$(date +%s)" -lt "$end_epoch" ]; do
        for tool in collector alloy; do
            if [ "$tool" = collector ]; then
                pod=$(kubectl -n log-sentinel-collector get pod -l app.kubernetes.io/component=collector -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
                pod_namespace=log-sentinel-collector
            else
                pod=$(kubectl -n apps get pod -l app=alloy-benchmark -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || true)
                pod_namespace=apps
            fi
            top=$(kubectl top pod "$pod" -n "$pod_namespace" --no-headers 2>/dev/null || true)
            cpu=$(printf '%s' "$top" | awk '{print $2}' | sed 's/m//' | awk 'NF {print $1+0; exit}')
            memory=$(printf '%s' "$top" | awk '{print $3}' | sed 's/Mi//' | awk 'NF {print ($1+0)*1048576; exit}')
            printf '%s,%s,steady,%s,%s,NA,NA,NA\n' "$tool" "$rate" "${cpu:-NA}" "${memory:-NA}" >> "$csv_file"
        done
        sleep 10
    done
    for tool in collector alloy; do
        if [ "$tool" = alloy ]; then query='{delivery_tool="alloy"}'; else query='{cluster="e2e"}'; fi
        response=$(curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query_range --data-urlencode "query=$query" --data-urlencode "start=$start_epoch""000000000" --data-urlencode "end=$end_epoch""999999999" --data-urlencode limit=50000)
        numbers=$(printf '%s' "$response" | grep -o 'sequence=[0-9][0-9]*' | sed 's/sequence=//' | sort -n | uniq || true)
        delivered=$(printf '%s\n' "$numbers" | awk 'NF {count++} END {print count+0}')
        minimum=$(printf '%s\n' "$numbers" | awk 'NF {if (count == 0 || $1 < minimum) minimum=$1; count++} END {print count ? minimum : -1}')
        maximum=$(printf '%s\n' "$numbers" | awk 'NF {maximum=$1; count++} END {print count ? maximum : -1}')
        missing=0; [ "$minimum" -ge 0 ] && missing=$((maximum - minimum + 1 - delivered))
        api_requests=$(kubectl get --raw=/metrics 2>/dev/null | awk -F ' ' '/apiserver_request_total.*collector/ {sum += $NF} END {if (sum == "") print "NA"; else print sum}' || true)
        printf '%s,%s,steady,NA,NA,%s,%s,%s\n' "$tool" "$rate" "$((delivered / duration))" "$missing" "${api_requests:-NA}" >> "$csv_file"
        kubectl patch svc loki -n monitoring --type=merge -p '{"spec":{"selector":{"app":"loki-outage"}}}'
        sleep 90
        kubectl patch svc loki -n monitoring --type=merge -p '{"spec":{"selector":{"app":"loki"}}}'
        recovery_deadline=$((SECONDS + 120))
        while [ "$SECONDS" -lt "$recovery_deadline" ]; do
            response=$(curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query_range --data-urlencode "query=$query" --data-urlencode "start=$start_epoch""000000000" --data-urlencode "end=$(date +%s)""999999999" --data-urlencode limit=50000 2>/dev/null || true)
            printf '%s' "$response" | grep -q sequence= && break
            sleep 5
        done
        outage_numbers=$(printf '%s' "$response" | grep -o 'sequence=[0-9][0-9]*' | sed 's/sequence=//' | sort -n | uniq || true)
        received=$(printf '%s\n' "$outage_numbers" | awk 'NF {count++} END {print count+0}')
        outage_minimum=$(printf '%s\n' "$outage_numbers" | awk 'NF {if (count == 0 || $1 < minimum) minimum=$1; count++} END {print count ? minimum : -1}')
        outage_maximum=$(printf '%s\n' "$outage_numbers" | awk 'NF {maximum=$1; count++} END {print count ? maximum : -1}')
        outage_missing=0; [ "$outage_minimum" -ge 0 ] && outage_missing=$((outage_maximum - outage_minimum + 1 - received))
        [ "$received" -gt 0 ] || { echo "$tool delivered no lines after the outage" >&2; exit 1; }
        printf '%s,%s,outage,NA,NA,NA,%s,NA\n' "$tool" "$rate" "$outage_missing" >> "$csv_file"
    done
done
{
    printf '| Tool | Rate | Phase | CPU (mCPU) | Memory (bytes) | Delivered/s | Lost sequences | API requests |\n'
    printf '|---|---:|---|---:|---:|---:|---:|---:|\n'
    awk -F, 'NR > 1 {printf "| %s | %s | %s | %s | %s | %s | %s | %s |\n", $1,$2,$3,$4,$5,$6,$7,$8}' "$csv_file"
} > "$markdown_file"
[ -s "$csv_file" ] && [ -s "$markdown_file" ] || { echo 'benchmark result files are empty' >&2; exit 1; }
printf 'PASS\tbenchmark artifacts\t%s and %s\n' "$csv_file" "$markdown_file"

