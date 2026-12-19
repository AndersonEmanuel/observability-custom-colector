package telemetry

import (
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestSecurityProviderTokensAreRedacted(t *testing.T) {
	secrets := []string{
		"AKIAABCDEFGHIJKLMNOP",
		"ghp_" + strings.Repeat("a", 36),
		"github_pat_" + strings.Repeat("B", 40),
		"glpat-" + strings.Repeat("c", 20),
		"xoxb-123456789012-abcdefghij",
		"npm_" + strings.Repeat("d", 36),
		"pypi-AgEIcHlwaS5vcmc" + strings.Repeat("e", 60),
		"AIza" + strings.Repeat("f", 35),
		"ya29." + strings.Repeat("g", 30),
		"sk_live_" + strings.Repeat("h", 24),
		"https://hooks.slack.com/services/T000/B000/XXXX",
		"https://discord.com/api/webhooks/1/abc",
		"Server=db;User Id=sa;AccountKey=abc123==",
		"postgres://user:pass@db:5432/x",
		`"client_secret": "with \"escaped\" quote"`,
		`secrets: {"a": {"b": "deep"}}`,
		"sig=abcdef",
	}
	counts := map[string]int{}
	for _, secret := range secrets {
		masked := MaskSecrets("before "+secret+" after", func(category string) { counts[category]++ })
		if strings.Contains(masked, secret) || !strings.Contains(masked, "[REDACTED]") {
			t.Errorf("%q -> %q", secret, masked)
		}
	}
	for _, category := range []string{CategoryProviderToken, CategoryWebhook, CategoryAssignment, CategoryConnectionString} {
		if counts[category] == 0 {
			t.Errorf("no count for %s: %v", category, counts)
		}
	}
	for _, plain := range []string{"signal=5 pypi-mirror-internal npm_install", "pipeline token_count is fine"} {
		if masked := MaskSecrets(plain, nil); masked != plain {
			t.Errorf("%q -> %q", plain, masked)
		}
	}
	if !SensitiveName("db_password") || !SensitiveName("X-Api-Key") || SensitiveName("message") || SensitiveName("signal") {
		t.Error("SensitiveName")
	}
}

func TestSecurityMaskingIsBounded(t *testing.T) {
	long := strings.Repeat("a@b.io ", 4000) // e-mail replacements grow the text past the bound
	if masked := MaskSecrets(long, nil); masked != Redacted {
		t.Errorf("growth past the bound must replace everything, got %d bytes", len(masked))
	}
	if masked := MaskSecrets(strings.Repeat("x", 100000), nil); len(masked) != maxMaskInput {
		t.Errorf("%d bytes", len(masked))
	}
	expressions := []*regexp.Regexp{regexp.MustCompile(`x`)}
	if masked, replaced := MaskExpressions(strings.Repeat("x", 4000), expressions); masked != Redacted || replaced == 0 {
		t.Errorf("%d bytes, %d", len(masked), replaced)
	}
	if masked, replaced := MaskExpressions("id cust-1 and cust-2", []*regexp.Regexp{regexp.MustCompile(`cust-\d`)}); masked != "id [REDACTED] and [REDACTED]" || replaced != 2 {
		t.Errorf("%q %d", masked, replaced)
	}
}

func TestMaskLuhn(t *testing.T) {
	cases := []struct {
		text, delimiters, want string
		replaced               int
	}{
		{"pay 4111111111111111 now", "", "pay X now", 1},
		{"4111111111111111", "", "X", 1},
		{"pay 4111 1111 1111 1111 now", " ", "pay X now", 1},
		{"pay 4111-1111-1111-1111- now", "-", "pay X- now", 1},
		{"pay 4111 1111 1111 1111 now", "", "pay 4111 1111 1111 1111 now", 0},
		{"order 4111111111111112", "", "order 4111111111111112", 0},
		{"short 79927398713", "", "short 79927398713", 0},
		{"two 4111111111111111 and 5500005555555559.", "", "two X and X.", 2},
		{"no digits", "", "no digits", 0},
	}
	for _, item := range cases {
		got, replaced := MaskLuhn(item.text, 13, item.delimiters, "X")
		if got != item.want || replaced != item.replaced {
			t.Errorf("%q: %q %d", item.text, got, replaced)
		}
	}
	if got, _ := MaskLuhn("79927398713", 0, "", "X"); got != "79927398713" {
		t.Error("minimum 0 disables")
	}
	if got, replaced := MaskLuhn("79927398713", 11, "", "X"); got != "X" || replaced != 1 {
		t.Errorf("%q", got)
	}
}

func TestSecurityLuhnAndCleaningAreLinear(t *testing.T) {
	start := time.Now()
	MaskLuhn(strings.Repeat("1 ", 1<<20), 13, " ", "X")
	CleanLog("\x1b]" + strings.Repeat("\x1b[", 1<<20))
	if time.Since(start) > 3*time.Second {
		t.Fatal("too slow")
	}
	cleaned := CleanLog("\x1b]0;title\x07red \x1b[1;31mbold\x1b[0m \x1b]8;;http://x\x1b\\link\x1b]8;;\x1b\\ \u009b31mc1 \x1bMrev")
	if cleaned != "red bold link c1 rev" {
		t.Errorf("%q", cleaned)
	}
	if unterminated := CleanLog("\x1b]" + strings.Repeat("y", 300) + " tail"); !strings.HasSuffix(unterminated, " tail") || len(unterminated) > 100 {
		t.Errorf("%q", unterminated)
	}
}
