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
}
cleanup() {
    for process_id in "${port_forward_pids[@]}"; do kill "$process_id" 2>/dev/null || true; done
    if [ "${KEEP:-0}" != 1 ] && [ "${cluster_created:-0}" = 1 ]; then
        kind delete cluster --name "$cluster_name" || true
    fi
}
trap 'status=$?; if [ "$status" -ne 0 ]; then logs; fi; cleanup; exit "$status"' EXIT

step 'check required tools'
for tool in docker kind kubectl curl; do command -v "$tool" >/dev/null || { echo "$tool is required" >&2; exit 2; }; done
if kind get clusters 2>/dev/null | grep -qx "$cluster_name"; then
    [ "${REUSE:-0}" = 1 ] || { echo "cluster $cluster_name already exists; set REUSE=1 to reuse it" >&2; exit 2; }
else
    kind create cluster --name "$cluster_name" --config "$test_directory/kind.yaml"
fi
cluster_created=1

step 'build and load images'
(cd "$root_directory" && docker build -t log-sentinel-collector:e2e -f Dockerfile .)
docker build -t log-sentinel-e2e-python "$test_directory/apps/python"
docker build -t log-sentinel-e2e-go "$test_directory/apps/go"
docker build -t log-sentinel-e2e-node "$test_directory/apps/node"
kind load docker-image log-sentinel-collector:e2e log-sentinel-e2e-python log-sentinel-e2e-go log-sentinel-e2e-node --name "$cluster_name"

step 'apply namespaces and monitoring components'
kubectl apply -f "$test_directory/manifests/namespaces.yaml"
kubectl apply -f "$test_directory/manifests/monitoring.yaml"
kubectl apply -f "$test_directory/manifests/metrics-server.yaml"
kubectl -n monitoring wait --for=condition=available deployment --all --timeout=300s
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
positive_checks_passed=1

sequence_response() {
    curl -fsS --get http://127.0.0.1:13100/loki/api/v1/query_range \
        --data-urlencode 'query={service_name="e2e-python"}' --data-urlencode 'limit=5000'
}
sequence_numbers() { printf '%s' "$1" | grep -o 'sequence=[0-9][0-9]*' | sed 's/sequence=//' | sort -n | uniq || true; }
assert_contiguous_sequences() {
    local label=$1 numbers=$2 minimum maximum received expected missing
    minimum=$(printf '%s\n' "$numbers" | awk 'NF {if (count == 0 || $1 < minimum) minimum=$1; count++} END {print count ? minimum : -1}')
    maximum=$(printf '%s\n' "$numbers" | awk 'NF {maximum=$1; count++} END {print count ? maximum : -1}')
    received=$(printf '%s\n' "$numbers" | awk 'NF {count++} END {print count + 0}')
    [ "$minimum" -ge 0 ] && [ "$maximum" -ge "$minimum" ] || { printf 'FAIL\t%s\tno sequence numbers\n' "$label" >&2; exit 1; }
    expected=$((maximum - minimum + 1)); missing=$((expected - received))
    if [ "$missing" -ne 0 ]; then
        printf 'FAIL\t%s\tmissing sequence numbers:\n' "$label" >&2
        seq "$minimum" "$maximum" | comm -23 - <(printf '%s\n' "$numbers") >&2
        exit 1
    fi
    printf '%s\t%s\t%s\t%s\n' "$minimum" "$maximum" "$received" "$missing"
}
# Retried batches arrive out of order after an outage: wait until the received range has no gaps.
wait_contiguous_sequences() {
    local label=$1 response numbers deadline=$((SECONDS + 300))
    while :; do
        response=$(sequence_response 2>/dev/null || true)
        numbers=$(sequence_numbers "$response")
        if [ -n "$numbers" ] && (assert_contiguous_sequences "$label" "$numbers" >/dev/null 2>&1); then
            assert_contiguous_sequences "$label" "$numbers"
            return
        fi
        if [ "$SECONDS" -ge "$deadline" ]; then
            [ -n "$numbers" ] || { echo "no log line reached Loki after: $label" >&2; exit 1; }
            assert_contiguous_sequences "$label" "$numbers"
            return
        fi
        sleep 5
    done
}
restart_collector_container() {
    local collector_pod=$1 before after deadline
    before=$(kubectl -n log-sentinel-collector get pod "$collector_pod" -o jsonpath='{.status.containerStatuses[?(@.name=="collector")].restartCount}')
    kubectl -n log-sentinel-collector exec "$collector_pod" -c queue-rebooter -- sh -c 'pidof log-sentinel-collector | xargs kill -TERM'
    deadline=$((SECONDS + 180))
    until after=$(kubectl -n log-sentinel-collector get pod "$collector_pod" -o jsonpath='{.status.containerStatuses[?(@.name=="collector")].restartCount}') && [ "${after:-0}" -gt "${before:-0}" ]; do
        [ "$SECONDS" -lt "$deadline" ] || { echo 'collector did not restart in place' >&2; exit 1; }
        sleep 2
    done
    printf '%s\t%s\n' "$before" "$after"
}

step 'measure default memory queue during a 90 second Loki outage'
kubectl -n monitoring scale deployment/loki --replicas=0
sleep 90
kubectl -n monitoring scale deployment/loki --replicas=1
kubectl -n monitoring wait --for=condition=available deployment/loki --timeout=300s
kill "${port_forward_pids[1]}" 2>/dev/null || true
kubectl -n monitoring port-forward svc/loki 13100:3100 >"$test_directory/loki-port-forward.log" 2>&1 & port_forward_pids[1]=$!
outage_result=$(wait_contiguous_sequences 'memory queue outage')
memory_outage_passed=1
printf 'PASS\tLoki outage with memory queue\tmin max received missing=%s\n' "$outage_result"

step 'measure disk queue during an outage and collector restart'
kubectl apply -k "$test_directory/manifests/collector-disk"
kubectl -n log-sentinel-collector rollout status deployment/log-sentinel-collector --timeout=300s
kubectl -n monitoring scale deployment/loki --replicas=0
sleep 90
collector_pod=$(kubectl -n log-sentinel-collector get pod -l app.kubernetes.io/component=collector -o jsonpath='{.items[0].metadata.name}')
restart_result=$(restart_collector_container "$collector_pod")
kubectl -n monitoring scale deployment/loki --replicas=1
kubectl -n monitoring wait --for=condition=available deployment/loki --timeout=300s
kill "${port_forward_pids[1]}" 2>/dev/null || true
kubectl -n monitoring port-forward svc/loki 13100:3100 >"$test_directory/loki-port-forward.log" 2>&1 & port_forward_pids[1]=$!
disk_result=$(wait_contiguous_sequences 'disk queue outage and restart')
[ "$(printf '%s' "$restart_result" | awk '{print $2}')" -gt "$(printf '%s' "$restart_result" | awk '{print $1}')" ] || exit 1
disk_outage_passed=1
printf 'PASS\tLoki outage with disk queue and collector restart\tmin max received missing=%s; restarts=%s\n' "$disk_result" "$restart_result"

step 'measure collector restart gap'
old_pod=$(kubectl -n log-sentinel-collector get pod -l app.kubernetes.io/component=collector -o jsonpath='{.items[0].metadata.name}')
kubectl -n log-sentinel-collector delete pod "$old_pod" --wait=false
deadline=$((SECONDS + 300))
until new_pod=$(kubectl -n log-sentinel-collector get pod -l app.kubernetes.io/component=collector -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.status.containerStatuses[0].ready}{"\n"}{end}' | awk -v old="$old_pod" '$1 != old && $2 == "true" { print $1; exit }') && [ -n "$new_pod" ]; do
    [ "$SECONDS" -lt "$deadline" ] || { echo 'collector did not become ready' >&2; exit 1; }
    sleep 2
done
collector_restart_passed=1
printf 'PASS\tcollector restart\tready after pod replacement\n'

if [ "${positive_checks_passed:-0}" = 1 ] && [ "${memory_outage_passed:-0}" = 1 ] &&
   [ "${disk_outage_passed:-0}" = 1 ] && [ "${collector_restart_passed:-0}" = 1 ]; then
    printf '\nFINAL RESULT\nPASS\tpositive telemetry and self metrics\nPASS\tmemory outage sequence assertion\nPASS\tdisk outage and restart sequence assertion\nPASS\tcollector restart\n'
fi
