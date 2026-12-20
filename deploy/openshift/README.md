# OpenShift example

Build and push an image, then replace `REPLACE_DIGEST` in `kustomization.yaml` with the digest
printed by `docker push`. It can also be obtained with `docker buildx imagetools inspect
IMAGE:TAG` or `skopeo inspect docker://IMAGE:TAG`; use the `sha256:...` value, not a mutable tag.
In PowerShell, the same commands are:

```powershell
docker push IMAGE:TAG
docker buildx imagetools inspect IMAGE:TAG
skopeo inspect docker://IMAGE:TAG
```

Apply the base without the optional Prometheus CRD:

```bash
oc apply -k deploy/openshift
sh scripts/namespaces.sh add log-sentinel-collector shop payments | oc apply -f -
sh scripts/namespaces.sh labels log-sentinel-collector shop payments | sh
```

## Namespace permissions

`sh scripts/namespaces.sh add` prints a Role and RoleBinding per monitored namespace for the
collector ServiceAccount. The role allows reads of pods, events, services, EndpointSlices,
workloads, autoscalers, disruption budgets, claims, quotas, and the optional resources the
collector inventories. It grants only `get` for `pods/log` and only `list` for
`metrics.k8s.io/pods` and inventory kinds that are only listed. The log reader's `GET /version`
uses Kubernetes' default API discovery permissions for authenticated clients.

Kubernetes makes a RoleBinding's `roleRef` immutable. If you used an older script that bound
`view` with the same name, delete that RoleBinding in each monitored namespace before applying
the new Role and RoleBinding. You can also bind OpenShift's broader `view` role as an alternative.
Check that it grants the resources required by your enabled signals, including metrics-server and
optional inventory APIs.

```bash
oc adm policy add-role-to-user view system:serviceaccount:log-sentinel-collector:log-sentinel-collector -n shop
```

The `labels` command adds `log-sentinel.io/traces=enabled` and records the collector namespace
in the `log-sentinel.io/traces-owner` annotation. Existing labels are preserved, including labels
set by older versions of the script. `unlabels` removes the enabled label only when the annotation
names this collector. Changes to the namespace between reading and patching it cause the patch to
fail. Rerun the command to inspect the latest state. When handing a trace label over to another
operator, remove the ownership annotation.

## Optional metrics scraping

With the Prometheus Operator CRDs installed and OpenShift user workload monitoring enabled,
apply the optional Service, ServiceMonitor, and alert rules:

```bash
oc apply -f deploy/openshift/servicemonitor.yaml
oc apply -f deploy/openshift/alerts.yaml
```

The Service exposes TCP 8081 and the ServiceMonitor scrapes `/metrics` under the
`log-sentinel-collector` job. Enable `COLLECTOR_SELF_METRICS_ENABLED` and keep the metrics
ServiceMonitor in the same namespace as the Service. The example NetworkPolicy allows both
`openshift-monitoring` and `openshift-user-workload-monitoring` to reach TCP 8081. Both optional
manifest files are listed in comments in `kustomization.yaml` for overlays that manage monitoring.

## Removal

Remove the deployment with `oc delete -k deploy/openshift`. Delete any optional monitoring resources
that you applied separately with `oc delete -f` and their corresponding manifest paths. Remove
namespace Roles, RoleBindings and collector-owned trace labels with
`sh scripts/namespaces.sh remove log-sentinel-collector shop payments | sh`.
