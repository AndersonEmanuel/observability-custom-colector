package telemetry

import (
	"strings"
	"testing"
)

// maskWithoutShortcuts is MaskSecrets with every pattern always tried.
func maskWithoutShortcuts(text string) string {
	text = cut(text, maxMaskInput)
	for _, rule := range secretPatterns {
		text = rule.pattern.ReplaceAllString(text, strings.ReplaceAll(rule.replacement, "$", "$$"))
		if len(text) > maxMaskInput {
			return Redacted
		}
	}
	return text
}

// The cheap checks that skip a pattern must never change what is masked.
func TestSecurityMaskShortcutsNeverSkipASecret(t *testing.T) {
	inputs := []string{
		"DB_PASSWORD=hunter2", "Password: hunter2", "PASSWD=x", "pwd=x", "ApiKey=abc", "api_key: abc",
		"API-KEY=abc", "api key = abc", "AccessKey=x", "access_key=x", "ACCOUNT_KEY=x", "private key: x",
		"PrivateKey=x", "client_secret=x", "SECRET: x", "x-sig=abc", "Signature=abc", "credentials=x",
		"auth_token=x", "TOKEN: x", `{"apiKey": "a b"}`, `{"Authorization": "Bearer abc"}`,
		"Authorization: BASIC dXNlcjpwYXNz", "bearer abc.def", "paſſword=hunter2", "ToKen=x",
		"key AKIAABCDEFGHIJKLMNOP", "ghp_" + strings.Repeat("a", 36), "xoxb-1234567890-abc",
		"hvs." + strings.Repeat("A", 30), "sk_live_" + strings.Repeat("a", 30), "AIza" + strings.Repeat("b", 35),
		"eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig", "postgres://user:pass@db:5432/x",
		"https://hooks.slack.com/services/T/B/x", "mail admin@example.com now",
		"benchmark-generator pod=x sequence=1", "GET /api/orders/1 200", "nothing here", "",
		"-----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY-----", "ünïcödé token=x",
	}
	for _, input := range inputs {
		if got, want := MaskSecrets(input, nil), maskWithoutShortcuts(input); got != want {
			t.Errorf("%q: masked %q, every pattern gives %q", input, got, want)
		}
	}
}

// Escape sequences in their 7-bit and C1 forms are still removed when the expression is skipped
// for other texts.
func TestSecurityCleanLogStillRemovesEscapes(t *testing.T) {
	for input, want := range map[string]string{
		"\x1b[31mERROR\x1b[0m x":   "ERROR x",
		"\u009b31mERROR\u009b0m x": "ERROR x",
		"\x1b]0;title\x07after":    "after",
		"\u009d0;title\u009cafter": "after",
		"plain line":               "plain line",
	} {
		if got := CleanLog(input); got != want {
			t.Errorf("%q: %q, want %q", input, got, want)
		}
	}
}
