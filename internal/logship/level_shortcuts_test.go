package logship

import (
	"testing"
	"unicode/utf8"

	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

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

// The check before the cleaning of a line must find every character that the cleaning removes.
func TestSecurityRemovableCharactersMatchesTheCleaning(t *testing.T) {
	for character := rune(0); character < 0x3000; character++ {
		if !utf8.ValidRune(character) {
			continue
		}
		line := "a" + string(character) + "b"
		if removed, found := telemetry.CleanLog(line) != line, removableCharacters([]byte(line)); removed != found {
			t.Errorf("U+%04X: removed %v, found %v", character, removed, found)
		}
	}
	for _, line := range []string{"\xc2", "\xd8", "\xe2\x80", "plain ASCII\t\r", "\x1b[31mred", "⁦x⁩"} {
		if removed, found := telemetry.CleanLog(line) != line && utf8.ValidString(line), removableCharacters([]byte(line)); removed != found {
			t.Errorf("%q: removed %v, found %v", line, removed, found)
		}
	}
}
