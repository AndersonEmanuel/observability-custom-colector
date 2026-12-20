#!/bin/sh
set -eu

usage() {
    printf '%s\n' "usage: $0 add|remove|labels|unlabels <collector-namespace> <namespace>..." >&2
    exit 2
}

valid_name() {
    case "$1" in
        ''|*[!a-z0-9-]*|-*|*-) return 1 ;;
    esac
    [ "${#1}" -le 63 ]
}

[ "$#" -ge 3 ] || usage
action=$1
collector_namespace=$2
shift 2
case "$action" in add|remove|labels|unlabels) ;; *) usage ;; esac
for namespace in "$collector_namespace" "$@"; do
    valid_name "$namespace" || { printf '%s\n' "invalid namespace" >&2; exit 2; }
done

if [ "$action" != add ]; then
    printf 'set -e\ncollector_namespace=%s\n' "$collector_namespace"
    cat <<'COMMANDS'
update_traces_label() {
    action=$1
    namespace=$2
    # Read ownership and resource version together. The patch fails on a concurrent update.
    template='{{printf "%q" .metadata.resourceVersion}} {{range $key, $value := .metadata.labels}}{{if eq $key "log-sentinel.io/traces"}}label {{if eq $value "enabled"}}enabled {{end}}{{end}}{{end}}{{range $key, $value := .metadata.annotations}}{{if eq $key "log-sentinel.io/traces-owner"}}owner {{if eq $value "'"$collector_namespace"'"}}ours {{end}}{{end}}{{end}}'
    state=$(oc get namespace "$namespace" --request-timeout=15s -o "go-template=$template")
    resource_version=${state%% *}
    flags=" ${state#* }"
    case "$action:$flags" in
        add:*" label "*|add:*" owner "*) return 0 ;;
        add:*) changes='"labels":{"log-sentinel.io/traces":"enabled"},"annotations":{"log-sentinel.io/traces-owner":"'"$collector_namespace"'"}' ;;
        remove:*" enabled "*"ours "*) changes='"labels":{"log-sentinel.io/traces":null},"annotations":{"log-sentinel.io/traces-owner":null}' ;;
        remove:*" ours "*) changes='"annotations":{"log-sentinel.io/traces-owner":null}' ;;
        remove:*) return 0 ;;
    esac
    oc patch namespace "$namespace" --request-timeout=15s --type=merge \
        -p '{"metadata":{"resourceVersion":'"$resource_version"','"$changes"'}}'
}
COMMANDS
fi

first_document=true
for namespace in "$@"; do
    case "$action" in
        add)
            if [ "$first_document" = false ]; then
                printf '%s\n' '---'
            fi
            cat <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: log-sentinel-collector
  namespace: '$namespace'
rules:
  - apiGroups: [""]
    resources: [pods, events, services, persistentvolumeclaims, resourcequotas]
    verbs: [get, list, watch]
  - apiGroups: [""]
    resources: [pods/log]
    verbs: [get]
  - apiGroups: [apps]
    resources: [replicasets, deployments, statefulsets, daemonsets]
    verbs: [get, list, watch]
  - apiGroups: [batch]
    resources: [jobs, cronjobs]
    verbs: [get, list, watch]
  - apiGroups: [discovery.k8s.io]
    resources: [endpointslices]
    verbs: [get, list, watch]
  - apiGroups: [autoscaling]
    resources: [horizontalpodautoscalers]
    verbs: [get, list, watch]
  - apiGroups: [policy]
    resources: [poddisruptionbudgets]
    verbs: [get, list, watch]
  - apiGroups: [apps.openshift.io]
    resources: [deploymentconfigs]
    verbs: [get, list, watch]
  - apiGroups: [metrics.k8s.io]
    resources: [pods]
    verbs: [list]
  - apiGroups: [networking.k8s.io]
    resources: [ingresses]
    verbs: [list]
  - apiGroups: [route.openshift.io]
    resources: [routes]
    verbs: [list]
  - apiGroups: [build.openshift.io]
    resources: [builds]
    verbs: [list]
  - apiGroups: [image.openshift.io]
    resources: [imagestreams]
    verbs: [list]
  - apiGroups: [cert-manager.io]
    resources: [certificates]
    verbs: [list]
  - apiGroups: [gateway.networking.k8s.io]
    resources: [httproutes]
    verbs: [list]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: log-sentinel-collector
  namespace: '$namespace'
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: log-sentinel-collector
subjects:
  - kind: ServiceAccount
    name: log-sentinel-collector
    namespace: '$collector_namespace'
EOF
            first_document=false
            ;;
        labels) printf 'update_traces_label add %s\n' "$namespace" ;;
        unlabels) printf 'update_traces_label remove %s\n' "$namespace" ;;
        remove)
            printf 'oc delete rolebinding log-sentinel-collector -n %s --ignore-not-found --request-timeout=15s\n' "$namespace"
            printf 'oc delete role log-sentinel-collector -n %s --ignore-not-found --request-timeout=15s\n' "$namespace"
            printf 'update_traces_label remove %s\n' "$namespace"
            ;;
    esac
done
