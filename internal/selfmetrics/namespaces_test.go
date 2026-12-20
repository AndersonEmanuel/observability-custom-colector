package selfmetrics

import (
	"os/exec"
	"strings"
	"testing"
)

func TestNamespaceScriptProducesSeparateSafeOutputs(t *testing.T) {
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("a POSIX shell is unavailable")
	}
	command := exec.Command(shell, "../../scripts/namespaces.sh", "add", "collector", "shop", "payments")
	output, err := command.Output()
	if err != nil {
		t.Fatal(err)
	}
	yaml := string(output)
	if strings.Contains(yaml, "oc ") || strings.Count(yaml, "kind: Role\n") != 4 ||
		strings.Count(yaml, "kind: RoleBinding\n") != 2 || strings.Count(yaml, "\n---\n") != 3 {
		t.Fatalf("add output was not YAML only: %s", output)
	}
	for _, rule := range []string{"resources: [pods/log]\n    verbs: [get]", "apiGroups: [metrics.k8s.io]", "resources: [endpointslices]", "namespace: 'collector'"} {
		if strings.Count(yaml, rule) != 2 {
			t.Errorf("missing per-namespace RBAC %q", rule)
		}
	}
	if strings.Contains(yaml, "ClusterRole") || strings.Contains(yaml, "secrets") || strings.Contains(yaml, "configmaps") {
		t.Fatal("namespace role contains broad permissions")
	}
}

func TestSecurityNamespaceScriptValidatesBeforeWriting(t *testing.T) {
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("a POSIX shell is unavailable")
	}
	for _, action := range []string{"add", "remove", "labels", "unlabels"} {
		command := exec.Command(shell, "../../scripts/namespaces.sh", action, "collector", "shop", "bad;exit")
		if output, err := command.Output(); err == nil || len(output) != 0 {
			t.Errorf("%s emitted output for invalid input: %q, %v", action, output, err)
		}
	}
}

func TestNamespaceScriptPreservesLabelOwnership(t *testing.T) {
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("a POSIX shell is unavailable")
	}
	const mock = `oc() {
    case "$1" in
        get) printf '%s\n' "$NAMESPACE_TEST_STATE" ;;
        patch) printf 'patch %s\n' "$*" ;;
        delete) printf 'delete %s %s\n' "$2" "$3" ;;
        *) return 1 ;;
    esac
}
`
	for _, testCase := range []struct {
		name, action, state, change string
	}{
		{"claim empty", "labels", "", `"log-sentinel.io/traces":"enabled"`},
		{"manual enabled", "labels", "label enabled ", ""},
		{"manual disabled", "labels", "label ", ""},
		{"owned by another", "labels", "owner ", ""},
		{"remove owned", "remove", "label enabled owner ours ", `"log-sentinel.io/traces":null`},
		{"remove manual", "remove", "label enabled ", ""},
		{"remove other owner", "remove", "label enabled owner ", ""},
		{"disable traces only", "unlabels", "label enabled owner ours ", `"log-sentinel.io/traces":null`},
		{"changed value", "unlabels", "label owner ours ", `"log-sentinel.io/traces-owner":null`},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			generate := exec.Command(shell, "../../scripts/namespaces.sh", testCase.action, "collector", "shop")
			script, err := generate.Output()
			if err != nil {
				t.Fatal(err)
			}
			run := exec.Command(shell)
			run.Env = append(run.Environ(), `NAMESPACE_TEST_STATE="123" `+testCase.state)
			run.Stdin = strings.NewReader(mock + string(script))
			output, err := run.CombinedOutput()
			if err != nil {
				t.Fatalf("%v: %s", err, output)
			}
			commands := string(output)
			if deletes := strings.Count(commands, "delete "); (testCase.action == "remove" && deletes != 2) ||
				(testCase.action != "remove" && deletes != 0) {
				t.Errorf("unexpected RBAC cleanup: %s", commands)
			}
			if testCase.change == "" {
				if strings.Contains(commands, "patch ") {
					t.Fatalf("modified an unowned label: %s", commands)
				}
				return
			}
			if !strings.Contains(commands, `"resourceVersion":"123"`) || !strings.Contains(commands, testCase.change) {
				t.Errorf("missing guarded patch: %s", commands)
			}
			if testCase.action == "labels" && !strings.Contains(commands, `"log-sentinel.io/traces-owner":"collector"`) {
				t.Errorf("missing owner annotation: %s", commands)
			}
			if testCase.name == "changed value" && strings.Contains(commands, `"log-sentinel.io/traces":null`) {
				t.Errorf("changed label was removed: %s", commands)
			}
		})
	}
}
