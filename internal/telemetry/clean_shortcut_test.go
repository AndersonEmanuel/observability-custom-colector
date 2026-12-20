package telemetry

import (
	"strings"
	"testing"
	"unicode"
)

// The ASCII shortcut of clean returns exactly what the full cleaning returns.
func TestSecurityCleanShortcutMatchesTheFullCleaning(t *testing.T) {
	full := func(text string, multiline bool) string {
		return strings.Map(func(character rune) rune {
			if multiline && (character == '\t' || character == '\n' || character == '\r') {
				return character
			}
			if unicode.IsControl(character) || unicode.Is(unicode.Bidi_Control, character) {
				return -1
			}
			return character
		}, strings.ToValidUTF8(text, "\uFFFD"))
	}
	for _, text := range []string{"plain", "tab\there\nline\r", "bell\a", "del\x7f", "nul\x00", "\xff\xfe bad",
		"bidi \u202e evil", "C1 \u0085 next", "ünïcode", "", "\x1b[31m"} {
		for _, multiline := range []bool{true, false} {
			if got, want := clean(text, multiline), full(text, multiline); got != want {
				t.Errorf("%q multiline=%v: %q, want %q", text, multiline, got, want)
			}
		}
	}
}
