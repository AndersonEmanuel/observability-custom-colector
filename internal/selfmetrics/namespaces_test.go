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
	if strings.Contains(string(output), "oc ") || strings.Count(string(output), "kind: RoleBinding") != 2 || strings.Count(string(output), "---") != 1 {
		t.Fatalf("add output was not YAML only: %s", output)
	}
	command = exec.Command(shell, "../../scripts/namespaces.sh", "labels", "collector", "shop")
	output, err = command.Output()
	if err != nil || string(output) != "oc label namespace shop log-sentinel.io/traces=enabled --overwrite\n" {
		t.Fatalf("labels output=%q err=%v", output, err)
	}
}
