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
scripts/namespaces.sh add log-sentinel-collector shop payments | oc apply -f -
scripts/namespaces.sh labels log-sentinel-collector shop payments | sh
```

The equivalent PowerShell pipeline is:

```powershell
sh scripts/namespaces.sh add log-sentinel-collector shop payments | oc apply -f -
sh scripts/namespaces.sh labels log-sentinel-collector shop payments | sh
```

Apply alerts only when the Prometheus Operator CRD is installed:

```bash
oc apply -f deploy/openshift/alerts.yaml
```

Remove the deployment and namespace bindings with `oc delete -k deploy/openshift` and
`scripts/namespaces.sh remove log-sentinel-collector shop payments | sh`.
