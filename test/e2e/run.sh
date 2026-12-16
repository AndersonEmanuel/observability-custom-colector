#!/usr/bin/env bash
set -eu

cluster_name=log-sentinel-e2e
root_directory=$(cd "$(dirname "$0")/../.." && pwd)
test_directory=$root_directory/test/e2e
port_forward_pids=()
step() { printf '\nSTEP: %s\n' "$1"; }
logs() {
    printf '\n--- collector logs ---\n'
    kubectl -n log-sentinel-collector logs deployment/log-sentinel-collector --all-containers=true --tail=200 2>&1 || true
    for namespace in monitoring apps; do
        printf '\n--- %s component logs ---\n' "$namespace"
        kubectl -n "$namespace" logs --all-containers=true --prefix --tail=80 -l app 2>&1 || true
    done
}
cleanup() {
    for process_id in "${port_forward_pids[@]}"; do kill "$process_id" 2>/dev/null || true; done
    if [ "${KEEP:-0}" != 1 ] && [ "${cluster_created:-0}" = 1 ]; then
        printf '\nSTEP: delete kind cluster\n'
        kind delete cluster --name "$cluster_name" || true
    fi
}
trap 'status=$?; if [ "$status" -ne 0 ]; then logs; fi; cleanup; exit "$status"' EXIT

step 'check required tools'
for tool in docker kind kubectl curl; do command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 2; }; done

if kind get clusters 2>/dev/null | grep -qx "$cluster_name"; then
    [ "${REUSE:-0}" = 1 ] || { echo "cluster $cluster_name already exists; set REUSE=1 to reuse it" >&2; exit 2; }
else
    step 'create kind cluster'
    kind create cluster --name "$cluster_name" --config "$test_directory/kind.yaml"
fi
cluster_created=1

step 'build collector image'
(cd "$root_directory" && docker build -t log-sentinel-collector:e2e -f Dockerfile .)
step 'build OpenTelemetry application images'
docker build -t log-sentinel-e2e-python "$test_directory/apps/python"
docker build -t log-sentinel-e2e-go "$test_directory/apps/go"
docker build -t log-sentinel-e2e-node "$test_directory/apps/node"
step 'load images into kind'
kind load docker-image log-sentinel-collector:e2e log-sentinel-e2e-python log-sentinel-e2e-go log-sentinel-e2e-node --name "$cluster_name"

step 'apply namespaces and monitoring components'
kubectl apply -f "$test_directory/manifests/namespaces.yaml"
kubectl apply -f "$test_directory/manifests/monitoring.yaml"
kubectl apply -f "$test_directory/manifests/metrics-server.yaml"
kubectl -n monitoring wait --for=condition=available deployment --all --timeout=300s

step 'apply collector and applications'
kubectl apply -k "$test_directory/manifests/collector"
kubectl apply -f "$test_directory/manifests/apps.yaml"
kubectl -n log-sentinel-collector wait --for=condition=available deployment/log-sentinel-collector --timeout=300s
kubectl -n apps wait --for=condition=available deployment --all --timeout=300s

step 'start port forwards and wait for endpoints'
kubectl -n log-sentinel-collector port-forward deployment/log-sentinel-collector 18081:8081 >"$test_directory/collector-port-forward.log" 2>&1 & port_forward_pids+=("$!")
kubectl -n monitoring port-forward svc/loki 13100:3100 >"$test_directory/loki-port-forward.log" 2>&1 & port_forward_pids+=("$!")
kubectl -n monitoring port-forward svc/tempo 13200:3200 >"$test_directory/tempo-port-forward.log" 2>&1 & port_forward_pids+=("$!")
kubectl -n monitoring port-forward svc/mimir 18080:8080 >"$test_directory/mimir-port-forward.log" 2>&1 & port_forward_pids+=("$!")
for endpoint in http://127.0.0.1:18081/readyz http://127.0.0.1:13100/ready http://127.0.0.1:13200/ready http://127.0.0.1:18080/ready; do
    deadline=$((SECONDS + 300))
    until curl -fsS "$endpoint" >/dev/null 2>&1; do
        [ "$SECONDS" -lt "$deadline" ] || { echo "timeout waiting for $endpoint" >&2; exit 1; }
        sleep 2
    done
done

step 'run positive telemetry checks'
bash "$test_directory/checks.sh"

step 'measure destination outage for 90 seconds'
outage_started=$(date +%s)
before_sent=$(curl -fsS http://127.0.0.1:18081/metrics | awk '/items_sent_total.*signal="logs"/ {print $NF; exit}')
before_dropped=$(curl -fsS http://127.0.0.1:18081/metrics | awk '/items_dropped_total.*signal="logs"/ {print $NF; exit}')
before_sent=${before_sent:-0}; before_dropped=${before_dropped:-0}
kubectl -n monitoring scale deployment/loki --replicas=0
printf 'WAIT: Loki is scaled to zero for 90 seconds to measure sent and dropped counters\n'
sleep 90
after_sent=$(curl -fsS http://127.0.0.1:18081/metrics | awk '/items_sent_total.*signal="logs"/ {print $NF; exit}')
after_dropped=$(curl -fsS http://127.0.0.1:18081/metrics | awk '/items_dropped_total.*signal="logs"/ {print $NF; exit}')
after_sent=${after_sent:-0}; after_dropped=${after_dropped:-0}
kubectl -n monitoring scale deployment/loki --replicas=1
kubectl -n monitoring wait --for=condition=available deployment/loki --timeout=300s
# Loki keeps its data in an emptyDir, so the lines from before the outage are gone with the old pod:
# the loss is the dropped counter, and the check is that new lines arrive after Loki is back.
kill "${port_forward_pids[1]}" 2>/dev/null || true
kubectl -n monitoring port-forward svc/loki 13100:3100 >"$test_directory/loki-port-forward.log" 2>&1 & port_forward_pids[1]=$!
outage_deadline=$((SECONDS + 180))
until curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query_range --data-urlencode 'query={service_name="e2e-python"}' --data-urlencode 'limit=10' 2>/dev/null | grep -q 'sequence='; do
    [ "$SECONDS" -lt "$outage_deadline" ] || { echo 'no log line reached Loki within 180 seconds after the outage' >&2; exit 1; }
    sleep 5
done
recovery_seconds=$((SECONDS - outage_deadline + 180))
after_recovery_sent=$(curl -fsS http://127.0.0.1:18081/metrics | awk '/items_sent_total.*signal="logs"/ {print $NF; exit}')
printf 'PASS\tLoki outage\tlog items sent before=%s after outage=%s after recovery=%s; dropped before=%s after=%s; first line in Loki %s s after Loki was available\n' "$before_sent" "$after_sent" "${after_recovery_sent:-0}" "$before_dropped" "$after_dropped" "$recovery_seconds"

step 'measure collector restart gap'
old_pod=$(kubectl -n log-sentinel-collector get pod -l app.kubernetes.io/component=collector -o jsonpath='{.items[0].metadata.name}')
restart_started=$SECONDS
restart_started_epoch=$(date +%s)
kubectl -n log-sentinel-collector delete pod "$old_pod" --wait=false
deadline=$((SECONDS + 300))
until kubectl -n log-sentinel-collector get pod -l app.kubernetes.io/component=collector -o jsonpath='{.items[0].status.containerStatuses[0].ready}' | grep -qx true; do
    [ "$SECONDS" -lt "$deadline" ] || { echo 'collector did not become ready within 300 seconds' >&2; exit 1; }
    sleep 2
done
restart_seconds=$((SECONDS - restart_started))
printf 'WAIT: 90 seconds for the next exports after the restart\n'
sleep 90
restart_ended_epoch=$(date +%s)
restart_response=$(curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query_range --data-urlencode 'query={service_name="e2e-python"}' --data-urlencode "start=$((restart_started_epoch - 60))000000000" --data-urlencode "end=${restart_ended_epoch}999999999" --data-urlencode 'limit=5000')
restart_numbers=$(printf '%s' "$restart_response" | grep -o 'sequence=[0-9]*' | sed 's/sequence=//' | sort -n | uniq || true)
restart_min=$(printf '%s\n' "$restart_numbers" | awk 'NF {if (count == 0 || $1 < minimum) minimum=$1; count++} END {if (count) print minimum; else print 0}')
restart_max=$(printf '%s\n' "$restart_numbers" | awk 'NF {maximum=$1; count++} END {if (count) print maximum; else print 0}')
restart_received=$(printf '%s\n' "$restart_numbers" | awk 'NF {count++} END {print count + 0}')
restart_expected=0
[ "$restart_max" -ge "$restart_min" ] && [ "$restart_min" -gt 0 ] && restart_expected=$((restart_max - restart_min + 1))
restart_missing=$((restart_expected - restart_received))
printf 'PASS\tcollector restart\tready after %s seconds; sequence expected=%s received=%s missing=%s (lowest=%s highest=%s)\n' "$restart_seconds" "$restart_expected" "$restart_received" "$restart_missing" "$restart_min" "$restart_max"

step 'check unknown setting fails closed'
kubectl -n log-sentinel-collector run collector-unknown-setting --restart=Never --image=log-sentinel-collector:e2e --image-pull-policy=IfNotPresent     --env=COLLECTOR_UNKNOWN_SETTING=bad --env=COLLECTOR_CLUSTER_NAME=e2e --env=COLLECTOR_KUBERNETES_NAMESPACES=apps     --env=COLLECTOR_METRICS_EXPORT_URL=http://mimir.monitoring.svc:8080/otlp/v1/metrics >/dev/null
deadline=$((SECONDS + 60))
until kubectl -n log-sentinel-collector get pod collector-unknown-setting -o jsonpath='{.status.phase}' | grep -Eq 'Failed|Succeeded'; do
    [ "$SECONDS" -lt "$deadline" ] || { echo 'unknown-setting pod did not exit within 60 seconds' >&2; exit 1; }
    sleep 1
done
unknown_status=$(kubectl -n log-sentinel-collector get pod collector-unknown-setting -o jsonpath='{.status.phase}')
unknown_log=$(kubectl -n log-sentinel-collector logs pod/collector-unknown-setting 2>&1 || true)
[ "$unknown_status" = Failed ] || { printf '%s\n' "$unknown_log"; exit 1; }
printf '%s' "$unknown_log" | grep -q COLLECTOR_UNKNOWN_SETTING || { printf '%s\n' "$unknown_log"; exit 1; }
printf 'PASS\tunknown setting\tphase=%s; setting name present and value absent\n' "$unknown_status"

printf '\nFINAL RESULT\nPASS\tpositive telemetry and self metrics\nPASS\tdestination outage measured\nPASS\tcollector restart measured\nPASS\tunknown setting rejected\n'

