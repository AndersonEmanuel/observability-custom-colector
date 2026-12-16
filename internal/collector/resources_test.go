package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	oldMeta   = `"metadata":{"name":"x","namespace":"shop","creationTimestamp":"2026-01-01T00:00:00Z"}`
	selecting = `{` + oldMeta + `,"spec":{"selector":{"app":"x"}}}`
)

// youngMeta is the metadata of an object created one minute ago.
func youngMeta() string {
	return fmt.Sprintf(`"metadata":{"name":"x","namespace":"shop","creationTimestamp":%q}`,
		now.Add(-time.Minute).Format(time.RFC3339))
}

// emptyState is a complete read that found nothing.
func emptyState() *kube.Resources {
	return &kube.Resources{
		Services: map[kube.ObjectKey]kube.Service{}, ReadyEndpoints: map[kube.ObjectKey]int{},
		LastBuilds:  map[kube.ObjectKey]kube.Build{},
		VolumeUsage: map[kube.ObjectKey]kube.VolumeUsage{},
		ServicesIn:  map[string]bool{"shop": true}, EndpointsIn: map[string]bool{"shop": true},
	}
}

func evaluateOne(t *testing.T, state *kube.Resources) telemetry.ResourceStatus {
	t.Helper()
	statuses := evaluateResources("prod-a", state, now)
	if len(statuses) != 1 {
		t.Fatalf("%d resources", len(statuses))
	}
	if statuses[0].Reasons == nil || statuses[0].Details == nil {
		t.Error("the schema refuses null reasons or details")
	}
	return statuses[0]
}

func expect(t *testing.T, label string, got telemetry.ResourceStatus, state string, reasons ...string) {
	t.Helper()
	if got.State != state || !slices.Equal(got.Reasons, append([]string{}, reasons...)) {
		t.Errorf("%s: %s %v, want %s %v", label, got.State, got.Reasons, state, reasons)
	}
}

func TestClaimStates(t *testing.T) {
	for _, testCase := range []struct {
		label, raw, state string
		reasons           []string
	}{
		{"bound", `{` + oldMeta + `,"status":{"phase":"Bound"}}`, "healthy", nil},
		{"lost", `{` + youngMeta() + `,"status":{"phase":"Lost"}}`, "critical", []string{"pvc_lost"}},
		{"pending", `{` + oldMeta + `,"status":{"phase":"Pending"}}`, "degraded", []string{"pvc_pending"}},
		{"new and pending", `{` + youngMeta() + `,"status":{"phase":"Pending"}}`, "healthy", nil},
		{"resizing", `{` + oldMeta + `,"status":{"phase":"Bound","conditions":[{"type":"FileSystemResizePending","status":"True"}]}}`, "degraded", []string{"resize_pending"}},
		{"resized", `{` + oldMeta + `,"status":{"phase":"Bound","conditions":[{"type":"Resizing","status":"False"}]}}`, "healthy", nil},
	} {
		state := emptyState()
		state.Claims = []kube.Claim{parse[kube.Claim](t, testCase.raw)}
		expect(t, testCase.label, evaluateOne(t, state), testCase.state, testCase.reasons...)
	}
}

func TestWorkloadStates(t *testing.T) {
	for _, testCase := range []struct {
		label, kind, raw, state string
		reasons                 []string
	}{
		{"complete", "deployments", `{"spec":{"replicas":2},"status":{"availableReplicas":2}}`, "healthy", nil},
		{"partial", "statefulsets", `{"spec":{"replicas":2},"status":{"availableReplicas":1}}`, "degraded", []string{"replicas_unavailable"}},
		{"omitted replicas and zero", "deployments", `{}`, "critical", []string{"replicas_unavailable"}},
		{"scaled to zero", "deployments", `{"spec":{"replicas":0}}`, "healthy", nil},
		{"stuck", "deployments", `{"status":{"availableReplicas":1,"conditions":[{"type":"Progressing","status":"False"}]}}`, "degraded", []string{"rollout_stuck"}},
		{"the worst reason wins", "deployments", `{"status":{"conditions":[{"type":"Progressing","status":"False"}]}}`, "critical", []string{"replicas_unavailable", "rollout_stuck"}},
		{"daemon set without nodes", "daemonsets", `{}`, "healthy", nil},
		{"daemon set", "daemonsets", `{"status":{"desiredNumberScheduled":3,"numberAvailable":2}}`, "degraded", []string{"replicas_unavailable"}},
	} {
		state := emptyState()
		workload := parse[kube.Workload](t, testCase.raw)
		workload.Kind = testCase.kind
		state.Workloads = []kube.Workload{workload}
		expect(t, testCase.label, evaluateOne(t, state), testCase.state, testCase.reasons...)
	}
}

func TestAutoscalerStates(t *testing.T) {
	for _, testCase := range []struct {
		label, raw, state string
		reasons           []string
	}{
		{"room left", `{"spec":{"maxReplicas":5},"status":{"currentReplicas":4}}`, "healthy", nil},
		{"at the maximum", `{"spec":{"maxReplicas":5},"status":{"currentReplicas":5}}`, "degraded", []string{"at_max_replicas"}},
		{"fixed size", `{"spec":{"minReplicas":5,"maxReplicas":5},"status":{"currentReplicas":5}}`, "healthy", nil},
		{"omitted minimum is one", `{"spec":{"maxReplicas":1},"status":{"currentReplicas":1}}`, "healthy", nil},
		{"inactive", `{"spec":{"maxReplicas":5},"status":{"conditions":[{"type":"ScalingActive","status":"False","reason":"FailedGetResourceMetric"}]}}`, "degraded", []string{"scaling_inactive"}},
		{"turned off", `{"spec":{"maxReplicas":5},"status":{"conditions":[{"type":"ScalingActive","status":"False","reason":"ScalingDisabled"}]}}`, "healthy", nil},
	} {
		state := emptyState()
		state.Autoscalers = []kube.Autoscaler{parse[kube.Autoscaler](t, testCase.raw)}
		expect(t, testCase.label, evaluateOne(t, state), testCase.state, testCase.reasons...)
	}
}

func TestCronJobStates(t *testing.T) {
	at := func(ago time.Duration) string { return now.Add(-ago).Format(time.RFC3339) }
	failed := fmt.Sprintf(`"lastScheduleTime":%q,"lastSuccessfulTime":%q`, at(time.Hour), at(25*time.Hour))
	for _, testCase := range []struct {
		label, raw, state string
		reasons           []string
	}{
		{"never ran", `{}`, "healthy", nil},
		{"failed", `{"status":{` + failed + `}}`, "degraded", []string{"last_run_failed"}},
		{"never succeeded", fmt.Sprintf(`{"status":{"lastScheduleTime":%q}}`, at(time.Hour)), "degraded", []string{"last_run_failed"}},
		{"running", `{"status":{"active":[{"name":"x-1"}],` + failed + `}}`, "healthy", nil},
		{"suspended", `{"spec":{"suspend":true},"status":{` + failed + `}}`, "healthy", nil},
		{"succeeded", fmt.Sprintf(`{"status":{"lastScheduleTime":%q,"lastSuccessfulTime":%q}}`, at(time.Hour), at(59*time.Minute)), "healthy", nil},
		{"just started", fmt.Sprintf(`{"status":{"lastScheduleTime":%q,"lastSuccessfulTime":%q}}`, at(time.Second), at(time.Hour)), "healthy", nil},
	} {
		state := emptyState()
		state.CronJobs = []kube.CronJob{parse[kube.CronJob](t, testCase.raw)}
		expect(t, testCase.label, evaluateOne(t, state), testCase.state, testCase.reasons...)
	}
}

func TestQuotaStates(t *testing.T) {
	for _, testCase := range []struct {
		hard, used, state, usage string
		reasons                  []string
	}{
		{`"pods":"100"`, `"pods":"89"`, "healthy", "89% pods", nil},
		{`"pods":"100"`, `"pods":"90"`, "degraded", "90% pods", []string{"quota_near_limit"}},
		{`"pods":"100"`, `"pods":"100"`, "critical", "100% pods", []string{"quota_exhausted"}},
		{`"memory":"1Gi","pods":"10"`, `"memory":"1000Mi","pods":"1"`, "degraded", "98% memory", []string{"quota_near_limit"}},
		{`"pods":"0"`, `"pods":"0"`, "healthy", "", nil}, // forbidden, not exhausted
		{`"pods":"10"`, ``, "healthy", "0% pods", nil},
		{`"pods":"many"`, `"pods":"1"`, "healthy", "", nil},
	} {
		state := emptyState()
		state.Quotas = []kube.Quota{parse[kube.Quota](t, `{"status":{"hard":{`+testCase.hard+`},"used":{`+testCase.used+`}}}`)}
		got := evaluateOne(t, state)
		expect(t, testCase.hard+" "+testCase.used, got, testCase.state, testCase.reasons...)
		if got.Details["highest_usage"] != testCase.usage {
			t.Errorf("highest usage %q, want %q", got.Details["highest_usage"], testCase.usage)
		}
	}
}

func TestVolumeUsageStates(t *testing.T) {
	for _, testCase := range []struct {
		space, inodes float64
		state         string
		reasons       []string
	}{
		{84.9, 84.9, "healthy", nil},
		{85, -1, "degraded", []string{"volume_near_limit"}},
		{94.9, 0, "degraded", []string{"volume_near_limit"}},
		{95, 0, "critical", []string{"volume_full"}},
		{10, 85, "degraded", []string{"volume_near_limit"}},
		{90, 100, "critical", []string{"volume_full"}},
	} {
		state := emptyState()
		state.Claims = []kube.Claim{parse[kube.Claim](t, `{`+oldMeta+`,"status":{"phase":"Bound"}}`)}
		state.VolumeUsage = map[kube.ObjectKey]kube.VolumeUsage{{Namespace: "shop", Name: "x"}: {Space: testCase.space, Inodes: testCase.inodes}}
		expect(t, fmt.Sprint(testCase.space, testCase.inodes), evaluateOne(t, state), testCase.state, testCase.reasons...)
	}
	state := emptyState()
	state.Claims = []kube.Claim{parse[kube.Claim](t, `{`+oldMeta+`,"status":{"phase":"Bound"}}`)}
	state.VolumeUsage = map[kube.ObjectKey]kube.VolumeUsage{{Namespace: "shop", Name: "x"}: {Space: 84.9, Inodes: -1}}
	details := evaluateOne(t, state).Details
	if _, known := details["inodes_used_percent"]; known || details["used_percent"] != "84" {
		t.Errorf("%v", details)
	}
}

func TestJobBudgetAndBuildStates(t *testing.T) {
	for _, testCase := range []struct{ raw, state, reason string }{
		{`{"conditions":[{"type":"Failed","status":"True"}]}`, "degraded", "job_failed"},
		{`{"conditions":[{"type":"Failed","status":"False"}]}`, "healthy", ""},
		{`{"conditions":[{"type":"Complete","status":"True"}],"completionTime":"2026-01-01T00:00:00Z"}`, "healthy", ""},
		{`{}`, "healthy", ""},
	} {
		state := emptyState()
		state.Jobs = []kube.Job{parse[kube.Job](t, `{`+oldMeta+`,"status":`+testCase.raw+`}`)}
		expectOne(t, testCase.raw, state, testCase.state, testCase.reason)
	}
	for _, testCase := range []struct{ raw, state, reason string }{
		{`{"currentHealthy":1,"desiredHealthy":2}`, "degraded", "below_minimum_healthy"},
		{`{"currentHealthy":2,"desiredHealthy":2,"disruptionsAllowed":0}`, "healthy", ""},
		{`{}`, "healthy", ""},
	} {
		state := emptyState()
		state.Budgets = []kube.DisruptionBudget{parse[kube.DisruptionBudget](t, `{`+oldMeta+`,"status":`+testCase.raw+`}`)}
		expectOne(t, testCase.raw, state, testCase.state, testCase.reason)
	}
	for phase, reason := range map[string]string{"Failed": "build_failed", "Error": "build_failed", "Complete": "", "Cancelled": ""} {
		state := emptyState()
		state.LastBuilds[kube.ObjectKey{Namespace: "shop", Name: "api"}] = parse[kube.Build](t, `{`+oldMeta+`,"status":{"phase":"`+phase+`"}}`)
		expectOne(t, phase, state, map[bool]string{true: "degraded", false: "healthy"}[reason != ""], reason)
		if got := evaluateOne(t, state); got.Name != "api" || got.Details["last_result"] != phase {
			t.Errorf("%+v", got)
		}
	}
}

func TestDeploymentConfigStatesAreThoseOfADeployment(t *testing.T) {
	for _, testCase := range []struct{ raw, state, reason string }{
		{`"spec":{"replicas":2},"status":{"availableReplicas":2}`, "healthy", ""},
		{`"spec":{"replicas":2},"status":{"availableReplicas":1}`, "degraded", "replicas_unavailable"},
		{`"spec":{"replicas":2}`, "critical", "replicas_unavailable"},
		{`"spec":{"replicas":0}`, "healthy", ""},
		{`"spec":{"replicas":0},"status":{"conditions":[{"type":"Progressing","status":"False","reason":"ProgressDeadlineExceeded"}]}`,
			"degraded", "rollout_stuck"},
	} {
		state := emptyState()
		workload := parse[kube.Workload](t, `{`+oldMeta+`,`+testCase.raw+`}`)
		workload.Kind = "deploymentconfigs"
		state.Workloads = []kube.Workload{workload}
		expectOne(t, testCase.raw, state, testCase.state, testCase.reason)
	}
}

func TestImageStreamStates(t *testing.T) {
	state := emptyState()
	state.ImageStreams = []kube.ImageStream{parse[kube.ImageStream](t, `{`+oldMeta+`,"status":{"tags":[
		{"tag":"good","conditions":[{"type":"ImportSuccess","status":"True"}]},{"tag":"pushed"},
		{"tag":"bad","conditions":[{"type":"ImportSuccess","status":"False"}]}]}}`)}
	expectOne(t, "one tag failed", state, "degraded", "import_failed")
	if got := evaluateOne(t, state).Details["failed_tags"]; got != "bad" {
		t.Error(got)
	}
	state.ImageStreams = []kube.ImageStream{parse[kube.ImageStream](t, `{`+oldMeta+`}`)}
	expectOne(t, "no tags", state, "healthy", "")
}

func TestCertificateStates(t *testing.T) {
	const notReady = `{"conditions":[{"type":"Ready","status":"False"}]}`
	at := func(field string, offset time.Duration) string {
		return `{"` + field + `":"` + now.Add(offset).Format(time.RFC3339) + `"}`
	}
	for _, testCase := range []struct{ label, meta, status, state, reason string }{
		{"expires now", oldMeta, at("notAfter", 0), "critical", "certificate_expired"},
		{"expires soon", oldMeta, at("notAfter", time.Second), "healthy", ""},
		{"not ready", oldMeta, notReady, "critical", "certificate_not_ready"},
		{"young", youngMeta(), notReady, "healthy", ""},
		{"renews late", oldMeta, at("renewalTime", -24*time.Hour-time.Second), "degraded", "renewal_overdue"},
		{"may still renew", oldMeta, at("renewalTime", -24*time.Hour), "healthy", ""},
		{"nothing known", oldMeta, `{}`, "healthy", ""},
	} {
		state := emptyState()
		state.Certificates = []kube.Certificate{parse[kube.Certificate](t, `{`+testCase.meta+`,"status":`+testCase.status+`}`)}
		expectOne(t, testCase.label, state, testCase.state, testCase.reason)
	}
	state := emptyState()
	state.Certificates = []kube.Certificate{parse[kube.Certificate](t, `{`+oldMeta+`}`)}
	if got := evaluateOne(t, state).Details; len(got) != 0 {
		t.Errorf("unknown dates gave %v", got)
	}
}

func TestHTTPRouteStates(t *testing.T) {
	const yes = `{"conditions":[{"type":"Accepted","status":"True"},{"type":"ResolvedRefs","status":"True"}]}`
	const no = `{"conditions":[{"type":"Accepted","status":"False"}]}`
	for _, testCase := range []struct{ parents, state, reason string }{
		{yes, "healthy", ""},
		{no, "critical", "route_not_admitted"},
		{no + `,` + yes, "healthy", ""},
		{`{"conditions":[{"type":"Accepted","status":"Unknown"}]}`, "healthy", ""},
		{``, "healthy", ""},
		{yes + `,{"conditions":[{"type":"Accepted","status":"True"},{"type":"ResolvedRefs","status":"False"}]}`,
			"critical", "references_unresolved"},
	} {
		state := emptyState()
		state.HTTPRoutes = []kube.HTTPRoute{parse[kube.HTTPRoute](t, `{`+oldMeta+`,"status":{"parents":[`+testCase.parents+`]}}`)}
		expectOne(t, testCase.parents, state, testCase.state, testCase.reason)
	}
}

// expectOne is expect for a state with one resource and at most one reason.
func expectOne(t *testing.T, label string, state *kube.Resources, want, reason string) {
	t.Helper()
	var reasons []string
	if reason != "" {
		reasons = []string{reason}
	}
	expect(t, label, evaluateOne(t, state), want, reasons...)
}
func TestServiceStates(t *testing.T) {
	for _, testCase := range []struct {
		label, raw, state string
		ready             int
		readable          bool
		reasons           []string
	}{
		{"ready", selecting, "healthy", 1, true, nil},
		{"no endpoint", selecting, "degraded", 0, true, []string{"no_ready_endpoints"}},
		{"new", `{` + youngMeta() + `,"spec":{"selector":{"app":"x"}}}`, "healthy", 0, true, nil},
		{"without selector", `{` + oldMeta + `,"spec":{"selector":{}}}`, "healthy", 0, true, nil},
		{"external name", `{` + oldMeta + `,"spec":{"type":"ExternalName","selector":{"app":"x"}}}`, "healthy", 0, true, nil},
		{"endpoints not readable", selecting, "unknown", 0, false, []string{"not_readable"}},
	} {
		state := emptyState()
		state.ReportServices = true
		key := kube.ObjectKey{Namespace: "shop", Name: "x"}
		state.Services[key] = parse[kube.Service](t, testCase.raw)
		state.ReadyEndpoints[key] = testCase.ready
		// The same name in another namespace must not help.
		state.ReadyEndpoints[kube.ObjectKey{Namespace: "pay", Name: "x"}] = 5
		state.EndpointsIn["shop"] = testCase.readable
		expect(t, testCase.label, evaluateOne(t, state), testCase.state, testCase.reasons...)
	}
}

// routed is a complete state where "alive" has endpoints, "dead" has none and "outside" needs none.
func routed(t *testing.T) *kube.Resources {
	state := emptyState()
	for name, raw := range map[string]string{
		"alive": selecting, "dead": selecting, "outside": `{` + oldMeta + `,"spec":{"type":"ExternalName"}}`,
		"fresh": `{` + youngMeta() + `,"spec":{"selector":{"app":"x"}}}`,
	} {
		service := parse[kube.Service](t, raw)
		service.Name = name
		state.Services[kube.ObjectKey{Namespace: "shop", Name: name}] = service
	}
	state.ReadyEndpoints[kube.ObjectKey{Namespace: "shop", Name: "alive"}] = 1
	return state
}

func TestIngressStates(t *testing.T) {
	const address = `"status":{"loadBalancer":{"ingress":[{"ip":"10.0.0.1"}]}}`
	to := func(names ...string) string {
		var paths []string
		for _, name := range names {
			paths = append(paths, fmt.Sprintf(`{"backend":{"service":{"name":%q}}}`, name))
		}
		return `"spec":{"rules":[{"host":"shop.example","http":{"paths":[` + strings.Join(paths, ",") + `]}}]}`
	}
	for _, testCase := range []struct {
		label, raw, state string
		reasons           []string
	}{
		{"works", `{` + oldMeta + `,` + to("alive", "outside") + `,` + address + `}`, "healthy", nil},
		{"no address", `{` + oldMeta + `,` + to("alive") + `}`, "degraded", []string{"no_address"}},
		{"new", `{` + youngMeta() + `,` + to("alive", "dead") + `}`, "healthy", nil},
		{"new service", `{` + oldMeta + `,` + to("fresh") + `,` + address + `}`, "healthy", nil},
		{"a live backend does not hide a dead one", `{` + oldMeta + `,` + to("alive", "dead") + `,` + address + `}`, "critical", []string{"backend_unavailable"}},
		{"missing", `{` + youngMeta() + `,` + to("gone") + `}`, "critical", []string{"backend_missing"}},
		{"every reason is kept", `{` + oldMeta + `,` + to("dead", "gone") + `}`, "critical", []string{"no_address", "backend_unavailable", "backend_missing"}},
		{"storage backend", `{` + oldMeta + `,"spec":{"defaultBackend":{"resource":{"kind":"Bucket","name":"b"}}},` + address + `}`, "healthy", nil},
	} {
		state := routed(t)
		state.Ingresses = []kube.Ingress{parse[kube.Ingress](t, testCase.raw)}
		expect(t, testCase.label, evaluateOne(t, state), testCase.state, testCase.reasons...)
	}

	// Without the facts nothing is invented, and another reason that is worse stays.
	state := routed(t)
	state.Ingresses = []kube.Ingress{parse[kube.Ingress](t, `{`+oldMeta+`,`+to("gone")+`,`+address+`}`)}
	state.ServicesIn["shop"] = false
	expect(t, "services not readable", evaluateOne(t, state), "unknown", "not_readable")
	state = routed(t)
	state.Ingresses = []kube.Ingress{parse[kube.Ingress](t, `{`+oldMeta+`,`+to("dead")+`}`)}
	state.EndpointsIn["shop"] = false
	expect(t, "endpoints not readable", evaluateOne(t, state), "degraded", "no_address", "not_readable")
}

func TestRouteStates(t *testing.T) {
	admission := func(values ...string) string {
		var routers []string
		for _, value := range values {
			routers = append(routers, `{"conditions":[{"type":"Admitted","status":"`+value+`"}]}`)
		}
		return `"status":{"ingress":[` + strings.Join(routers, ",") + `]}`
	}
	const to = `"spec":{"host":"shop.example","to":{"kind":"Service","name":"alive"},"tls":{"termination":"edge"}}`
	for _, testCase := range []struct {
		label, raw, state string
		reasons           []string
	}{
		{"admitted", `{` + oldMeta + `,` + to + `,` + admission("True") + `}`, "healthy", nil},
		{"refused", `{` + oldMeta + `,` + to + `,` + admission("False") + `}`, "critical", []string{"route_not_admitted"}},
		{"admitted by one router", `{` + oldMeta + `,` + to + `,` + admission("False", "True") + `}`, "healthy", nil},
		{"not seen by a router yet", `{` + oldMeta + `,` + to + `}`, "healthy", nil},
		{"alternate backend", `{` + oldMeta + `,"spec":{"to":{"name":"alive"},"alternateBackends":[{"kind":"Service","name":"gone"}]}}`, "critical", []string{"backend_missing"}},
	} {
		state := routed(t)
		state.Routes = []kube.Route{parse[kube.Route](t, testCase.raw)}
		expect(t, testCase.label, evaluateOne(t, state), testCase.state, testCase.reasons...)
	}
}

// everyResource is one resource of each kind, with every detail.
func everyResource(t *testing.T) *kube.Resources {
	state := routed(t)
	state.ReportServices = true
	delete(state.Services, kube.ObjectKey{Namespace: "shop", Name: "fresh"})
	delete(state.Services, kube.ObjectKey{Namespace: "shop", Name: "dead"})
	delete(state.Services, kube.ObjectKey{Namespace: "shop", Name: "outside"})
	key := kube.ObjectKey{Namespace: "shop", Name: "alive"}
	state.Services[key] = parse[kube.Service](t, `{"metadata":{"name":"alive","namespace":"shop",
		"creationTimestamp":"2026-01-01T00:00:00Z"},"spec":{"selector":{"a":"b"},"ports":[{"port":80},{"port":53,"protocol":"UDP"}]}}`)
	state.Claims = []kube.Claim{parse[kube.Claim](t, `{`+oldMeta+`,"spec":{"storageClassName":"fast",
		"accessModes":["ReadWriteOnce"],"resources":{"requests":{"storage":"20Gi"}}},
		"status":{"phase":"Bound","capacity":{"storage":"10Gi"}}}`)}
	state.VolumeUsage[kube.ObjectKey{Namespace: "shop", Name: "x"}] = kube.VolumeUsage{Space: 85, Inodes: 90}
	state.Ingresses = []kube.Ingress{parse[kube.Ingress](t, `{`+oldMeta+`,"spec":{"ingressClassName":"nginx",
		"tls":[{"secretName":"s"}],"rules":[{"host":"shop.example","http":{"paths":[{"backend":{"service":{"name":"alive"}}}]}}]},
		"status":{"loadBalancer":{"ingress":[{"hostname":"lb.example"}]}}}`)}
	state.Routes = []kube.Route{parse[kube.Route](t, `{`+oldMeta+`,"spec":{"host":"shop.example",
		"to":{"kind":"Service","name":"alive"},"tls":{"termination":"edge"}}}`)}
	for _, kind := range []string{"deployments", "statefulsets", "daemonsets"} {
		workload := parse[kube.Workload](t, `{`+oldMeta+`,"spec":{"replicas":2},"status":{"availableReplicas":0}}`)
		workload.Kind = kind
		state.Workloads = append(state.Workloads, workload)
	}
	state.Autoscalers = []kube.Autoscaler{parse[kube.Autoscaler](t, `{`+oldMeta+`,"spec":{"maxReplicas":5}}`)}
	state.CronJobs = []kube.CronJob{parse[kube.CronJob](t, `{`+oldMeta+`,"spec":{"schedule":"0 3 * * *"},
		"status":{"lastScheduleTime":"2026-01-02T03:00:00Z","lastSuccessfulTime":"2026-01-02T03:01:00Z"}}`)}
	state.Quotas = []kube.Quota{parse[kube.Quota](t, `{`+oldMeta+`,"status":{"hard":{"pods":"10"},"used":{"pods":"9"}}}`)}
	state.Jobs = []kube.Job{parse[kube.Job](t, `{`+oldMeta+`,"status":{"conditions":[{"type":"Failed","status":"True"}]}}`)}
	state.Budgets = []kube.DisruptionBudget{parse[kube.DisruptionBudget](t,
		`{`+oldMeta+`,"status":{"currentHealthy":1,"desiredHealthy":2,"disruptionsAllowed":0}}`)}
	config := parse[kube.Workload](t, `{`+oldMeta+`,"spec":{"replicas":2}}`)
	config.Kind = "deploymentconfigs"
	state.Workloads = append(state.Workloads, config)
	state.LastBuilds[kube.ObjectKey{Namespace: "shop", Name: "x"}] = parse[kube.Build](t,
		`{`+oldMeta+`,"status":{"phase":"Failed","completionTimestamp":"2026-01-02T00:00:00Z"}}`)
	state.ImageStreams = []kube.ImageStream{parse[kube.ImageStream](t, `{`+oldMeta+`,"status":{"tags":[{"tag":"latest","conditions":[{"type":"ImportSuccess","status":"False"}]}]}}`)}
	state.Certificates = []kube.Certificate{parse[kube.Certificate](t, `{`+oldMeta+`,"spec":{"dnsNames":["shop.example"]},"status":{"notAfter":"2025-01-01T00:00:00Z","renewalTime":"2025-01-01T00:00:00Z"}}`)}
	state.HTTPRoutes = []kube.HTTPRoute{parse[kube.HTTPRoute](t, `{`+oldMeta+`,"spec":{"hostnames":["shop.example"]},"status":{"parents":[{"conditions":[{"type":"Accepted","status":"False"}]}]}}`)}
	return state
}

func TestResourceBatchContract(t *testing.T) {
	statuses := evaluateResources("prod-a", everyResource(t), now)
	batches, err := telemetry.NewBuilder("prod-a", "test", 1000).Build(nil, nil, nil, statuses)
	if err != nil || len(batches) != 1 {
		t.Fatalf("%d batches, %v", len(batches), err)
	}
	got := parse[map[string]any](t, string(batches[0]))
	got["batch_id"] = "00000000-0000-4000-8000-000000000000"
	text, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	text = append(text, '\n')
	const path = "testdata/batch-resources.json"
	if *update {
		if err := os.WriteFile(path, text, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(text, bytes.ReplaceAll(want, []byte("\r\n"), []byte("\n"))) {
		t.Errorf("the envelope changed; run go test ./internal/collector -update and the Python test\n%s", text)
	}
}

func TestSecurityDetailsAreCleanAndShort(t *testing.T) {
	long := strings.Repeat("é", 200)
	verdictValue := &verdict{state: stateHealthy, details: map[string]string{}}
	verdictValue.set("phase", "a\nb\x1b[31m\u202e password=hunter2")
	verdictValue.set("class", long)
	verdictValue.names("hosts", []string{long, long, long, "d", "e", "f", "g"})
	verdictValue.names("backends", []string{"a", "b", "c", "d", "e", "f", "g"})
	for name, value := range verdictValue.details {
		if len(value) > telemetry.MaxResourceDetail || strings.ContainsAny(value, "\n\x1b\u202e") || !json.Valid([]byte(`"`+value+`"`)) {
			t.Errorf("%s is %q", name, value)
		}
	}
	if strings.Contains(verdictValue.details["phase"], "hunter2") {
		t.Error("a password was kept")
	}
	if got := verdictValue.details["backends"]; got != "a, b, c, d, e (+2)" {
		t.Errorf("backends %q", got)
	}
	if got := verdictValue.details["hosts"]; !strings.HasSuffix(got, " (+6)") {
		t.Errorf("hosts %q", got)
	}
}

// fakeResources answers each read with the next function.
type fakeResources struct {
	reads chan func(context.Context) (*kube.Resources, error)
}

func (reader fakeResources) ReadResources(requestContext context.Context, _ []string) (*kube.Resources, error) {
	select {
	case read := <-reader.reads:
		return read(requestContext)
	case <-requestContext.Done():
		return nil, requestContext.Err()
	case <-time.After(5 * time.Second):
		return nil, context.DeadlineExceeded
	}
}

func TestAHangingReadDelaysNeitherTheCyclesNorTheShutdown(t *testing.T) {
	loop, transport, _ := newTestLoop(t, &fakeReader{})
	hanging := make(chan struct{})
	reader := fakeResources{reads: make(chan func(context.Context) (*kube.Resources, error), 1)}
	reader.reads <- func(requestContext context.Context) (*kube.Resources, error) {
		close(hanging)
		select {
		case <-requestContext.Done():
		case <-time.After(5 * time.Second):
			return nil, context.DeadlineExceeded
		}
		return nil, requestContext.Err()
	}
	loop.resources = NewResourceWatch("prod-a", nil, reader, slog.New(slog.DiscardHandler))
	shutdownContext, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		loop.resources.Run(shutdownContext, time.Hour)
		close(done)
	}()
	select {
	case <-hanging:
	case <-time.After(time.Second):
		t.Fatal("resource read did not start")
	}
	cycle(t, loop)
	if len(transport.sent) != 1 {
		t.Errorf("%d batches", len(transport.sent))
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the reader did not stop")
	}
}

func TestAReadingIsSentOnceAndFailuresAreLoggedOnce(t *testing.T) {
	var logs bytes.Buffer
	failed := emptyState()
	failed.Claims = []kube.Claim{parse[kube.Claim](t, `{`+oldMeta+`}`)}
	failed.Failures = []kube.ReadFailure{{Kind: "cronjobs", Namespace: "shop", Reason: "http_403"}}
	failed.Skipped = 4
	reader := fakeResources{reads: make(chan func(context.Context) (*kube.Resources, error), 4)}
	answer := func(state *kube.Resources, err error) {
		reader.reads <- func(context.Context) (*kube.Resources, error) { return state, err }
	}
	watch := NewResourceWatch("prod-a", nil, reader, slog.New(slog.NewTextHandler(&logs, nil)))
	answer(failed, nil)
	watch.read(t.Context())
	if got := watch.take(); len(got) != 1 || watch.take() != nil {
		t.Errorf("the reading is %v and must be taken once", got)
	}
	answer(failed, nil)
	watch.read(t.Context())
	if got := logs.String(); strings.Count(got, "shop/cronjobs:http_403") != 1 || !strings.Contains(got, "skipped=4") {
		t.Errorf("log:\n%s", got)
	}
	answer(emptyState(), nil)
	watch.read(t.Context())
	if !strings.Contains(logs.String(), "every chosen resource can be read") {
		t.Errorf("log:\n%s", logs.String())
	}
	answer(nil, errors.New("stopped"))
	watch.read(t.Context())
}

// A Route holds its private key. The whole path is searched: API, reader, batches and logs.
func TestSecurityNothingForbiddenLeavesTheCluster(t *testing.T) {
	const object = `{"metadata":{"name":"x","namespace":"shop","creationTimestamp":"2026-01-01T00:00:00Z",
		"annotations":{"a":"SENTINEL-annotation"},"labels":{"l":"SENTINEL-label"}},
		"spec":{"host":"shop.example","to":{"kind":"Service","name":"gone"},
		"tls":{"termination":"edge","key":"SENTINEL-key","certificate":"SENTINEL-certificate","caCertificate":"SENTINEL-ca"}},
		"status":{"ingress":[{"conditions":[{"type":"Admitted","status":"False","reason":"SENTINEL-reason","message":"SENTINEL-message"}]}]}}`
	const deployment = `{"metadata":{"name":"x","namespace":"shop"},"spec":{"template":{"spec":{"containers":[
		{"name":"a","env":[{"name":"P","value":"SENTINEL-env"}]}]}}}}`
	const extended = `{"metadata":{"name":"x","namespace":"shop","annotations":{"a":"SENTINEL-annotation"},"labels":{"l":"SENTINEL-label"},"ownerReferences":[{"kind":"BuildConfig","name":"x"}]},"spec":{"secretName":"SENTINEL-secret","source":{"git":{"uri":"SENTINEL-source"}},"strategy":{"type":"SENTINEL-strategy"},"template":{"spec":{"containers":[{"env":[{"value":"SENTINEL-env"}]}]}},"backendRefs":[{"name":"SENTINEL-backend"}]},"status":{"phase":"Failed","completionTimestamp":"2026-01-02T00:00:00Z","logSnippet":"SENTINEL-log","conditions":[{"type":"Failed","status":"True","message":"SENTINEL-message","reason":"SENTINEL-reason"}],"tags":[{"tag":"latest","from":{"name":"SENTINEL-image"}}]}}`
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case strings.HasSuffix(request.URL.Path, "/routes"):
			_, _ = fmt.Fprintf(writer, `{"items":[%s]}`, object)
		case strings.HasSuffix(request.URL.Path, "/deployments"):
			_, _ = fmt.Fprintf(writer, `{"items":[%s]}`, deployment)
		case strings.HasSuffix(request.URL.Path, "/cronjobs"):
			http.Error(writer, "SENTINEL-error", http.StatusForbidden)
		case strings.HasSuffix(request.URL.Path, "/jobs"), strings.HasSuffix(request.URL.Path, "/poddisruptionbudgets"), strings.HasSuffix(request.URL.Path, "/deploymentconfigs"), strings.HasSuffix(request.URL.Path, "/builds"), strings.HasSuffix(request.URL.Path, "/imagestreams"), strings.HasSuffix(request.URL.Path, "/certificates"), strings.HasSuffix(request.URL.Path, "/httproutes"):
			_, _ = fmt.Fprintf(writer, `{"items":[%s]}`, extended)
		default:
			_, _ = fmt.Fprint(writer, `{"items":[]}`)
		}
	}))
	defer server.Close()
	dir := t.TempDir()
	token, certificateAuthority := filepath.Join(dir, "token"), filepath.Join(dir, "ca")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := errors.Join(os.WriteFile(token, []byte("SENTINEL-token"), 0o600), os.WriteFile(certificateAuthority, certificate, 0o600)); err != nil {
		t.Fatal(err)
	}
	client, err := kube.NewClient(server.URL, token, certificateAuthority, []string{"shop"}, 100)
	if err != nil {
		t.Fatal(err)
	}
	loop, transport, logs := newTestLoop(t, &fakeReader{})
	loop.resources = NewResourceWatch("prod-a", []string{"routes", "deployments", "cronjobs", "jobs", "poddisruptionbudgets", "deploymentconfigs", "builds", "imagestreams", "certificates", "httproutes"}, client, loop.log)
	loop.resources.read(t.Context())
	cycle(t, loop)
	sent := bytes.Join(transport.raw, nil)
	if text := string(sent); !strings.Contains(text, "route_not_admitted") || !strings.Contains(text, "replicas_unavailable") {
		t.Errorf("the resources are missing: %s", text)
	}
	for _, kind := range []string{"jobs", "poddisruptionbudgets", "deploymentconfigs", "builds", "imagestreams", "certificates", "httproutes"} {
		if count := strings.Count(string(sent), `"kind":"`+kind+`"`); count != 1 {
			t.Errorf("sent %s %d times, want once", kind, count)
		}
	}
	if strings.Contains(string(sent), "SENTINEL") || strings.Contains(logs.String(), "SENTINEL") {
		t.Errorf("forbidden text left the cluster\n%s\n%s", sent, logs)
	}
}
