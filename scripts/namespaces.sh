#!/bin/sh
set -eu

usage() {
    printf '%s\n' "usage: $0 add|remove|labels <collector-namespace> <namespace>..." >&2
    exit 2
}

valid_name() {
    case "$1" in
        ''|*[!a-z0-9-]*) return 1 ;;
    esac
    [ "${#1}" -le 63 ] || return 1
    case "$1" in -*) return 1 ;; esac
    case "$1" in *-) return 1 ;; esac
}

[ "$#" -ge 3 ] || usage
action=$1
collector_namespace=$2
shift 2
case "$action" in add|remove|labels) ;; *) usage ;; esac
valid_name "$collector_namespace" || { printf '%s\n' "invalid namespace" >&2; exit 2; }

first_document=true
for namespace in "$@"; do
    valid_name "$namespace" || { printf '%s\n' "invalid namespace" >&2; exit 2; }
    if [ "$action" = add ]; then
        if [ "$first_document" = false ]; then
            printf '%s\n' '---'
        fi
        cat <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: log-sentinel-collector
  namespace: $namespace
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: view
subjects:
  - kind: ServiceAccount
    name: log-sentinel-collector
    namespace: $collector_namespace
EOF
        first_document=false
    elif [ "$action" = labels ]; then
        printf '%s\n' "oc label namespace $namespace log-sentinel.io/traces=enabled --overwrite"
    else
        printf '%s\n' "oc delete rolebinding log-sentinel-collector -n $namespace"
        printf '%s\n' "oc label namespace $namespace log-sentinel.io/traces-"
    fi
done
