package logship

import "testing"

// levelWithoutShortcuts is levelOf for a plain line with both expressions always tried.
func levelWithoutShortcuts(content []byte) string {
	head := content[:min(len(content), levelWindow)]
	if match := levelField.FindSubmatch(head); match != nil {
		return string(match[1])
	}
	return string(levelWord.Find(head))
}

// The cheap checks before the level expressions must never change the level found.
func TestLevelShortcutsNeverChangeTheLevel(t *testing.T) {
	for _, text := range []string{
		"2026 INFO started", "level=error boom", "LEVEL=Warn x", `lvl="debug" y`, "severity='fatal' z",
		"ſeverity=error long s", "Level=info and ERROR", "WARNING disk", "ERRORS are not a level",
		"no level here", "", "INFOx", "x PANIC: y", "CRITICAL", "sequence=1 pod=a", "ünïcode level=warn",
	} {
		if got, want := levelOf([]byte(text)), levelWithoutShortcuts([]byte(text)); got != want {
			t.Errorf("%q: %q, every expression gives %q", text, got, want)
		}
	}
}
