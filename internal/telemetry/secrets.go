package telemetry

import (
	"regexp"
	"strings"
)

// Redacted replaces every recognized credential, whole: never a prefix, a hash or a share of it.
const Redacted = "[REDACTED]"

// The categories of MaskSecrets, a fixed vocabulary for metrics.
const (
	CategoryPrivateKey       = "private_key"
	CategoryProviderToken    = "provider_token"
	CategoryWebhook          = "webhook"
	CategoryJWT              = "jwt"
	CategoryAuthorization    = "authorization"
	CategoryConnectionString = "connection_string"
	CategoryAssignment       = "assignment"
	CategoryEmail            = "email"
)

// sensitiveWords name the keys whose values are credentials, in a text or in a decoded document.
const sensitiveWords = `bearer|token|api[_ -]?key|access[_ -]?key|secret|passw(?:or)?d|pwd|authorization|` +
	`account[_ -]?key|private[_ -]?key|signature|credential|\bsig\b`

var sensitiveName = regexp.MustCompile(`(?i)` + sensitiveWords)

// SensitiveName reports whether a key of a JSON or logfmt document names a credential, so that its
// decoded value is never kept.
func SensitiveName(name string) bool { return sensitiveName.MatchString(name) }

type detector struct {
	category string
	// prefix, when set, must appear in the text for the pattern to be tried at all.
	prefix      string
	pattern     *regexp.Regexp
	replacement string
}

// Go's regexp is an RE2 engine: linear time on any input. The provider tokens are the prevalent
// ones of Alloy's Gitleaks rules, with their fixed prefixes.
var secretPatterns = []detector{
	{CategoryPrivateKey, "PRIVATE KEY", regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?s:.*?)(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`), Redacted},
	{CategoryProviderToken, "", regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b` +
		`|\bgh[pousr]_[A-Za-z0-9]{20,}|\bgithub_pat_[A-Za-z0-9_]{22,}` +
		`|\b(?:glpat|glrt|gldt|glptt)-[A-Za-z0-9_-]{20,}|\bGR1348941[A-Za-z0-9_-]{20,}` +
		`|\bxox[abeoprs]-[A-Za-z0-9-]{10,}|\bxapp-[0-9]-[A-Za-z0-9-]{10,}` +
		`|\bnpm_[A-Za-z0-9]{36}\b|\bpypi-AgEIcHlwaS5vcmc[A-Za-z0-9_-]{50,}` +
		`|\bAIza[0-9A-Za-z_-]{35}\b|\bya29\.[0-9A-Za-z_-]{20,}` +
		`|\b[rs]k_live_[0-9A-Za-z]{24,}|\bSG\.[0-9A-Za-z_-]{22}\.[0-9A-Za-z_-]{43}\b` +
		`|\bdop_v1_[a-f0-9]{64}\b|\bhvs\.[A-Za-z0-9_-]{24,}`), Redacted},
	{CategoryWebhook, "://", regexp.MustCompile(`(?i)https?://(?:hooks\.slack\.com/(?:services|workflows)/|discord(?:app)?\.com/api/webhooks/|[a-z0-9.-]+\.webhook\.office\.com/)[^\s"'<>]+`), Redacted},
	{CategoryJWT, "eyJ", regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]*)?`), Redacted},
	{CategoryAuthorization, "", regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[^\s,;"']+`), Redacted},
	// user:password@host in a URL or a connection string.
	{CategoryConnectionString, "://", regexp.MustCompile(`://[^\s/@]*@`), "://" + Redacted + "@"},
	// DB_PASSWORD=x, "apiKey": "x y", token: x. A value that opens an object or a list is
	// redacted to the end of the text: its end cannot be found safely with an expression.
	{CategoryAssignment, "", regexp.MustCompile(`(?i)[a-z0-9_.-]*(?:` + sensitiveWords + `)[a-z0-9_.-]*["']?\s*[:=]\s*` +
		`(?:"(?:\\.|[^"\\])*"?|'(?:\\.|[^'\\])*'?|[\[{](?s:.*)|[^\s,;]+)`), Redacted},
	{CategoryEmail, "@", regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`), "[EMAIL]"},
}

// MaskSecrets masks the credentials and e-mail addresses of a cleaned text, cut to the masking
// bound first. count, when not nil, receives the category of every replacement. If a replacement
// ever made the text grow past the bound, the whole text is replaced, so that no part of it is
// left unscanned.
func MaskSecrets(text string, count func(category string)) string {
	text = cut(text, maxMaskInput)
	for _, rule := range secretPatterns {
		if rule.prefix != "" && !strings.Contains(text, rule.prefix) {
			continue
		}
		text = rule.pattern.ReplaceAllStringFunc(text, func(string) string {
			if count != nil {
				count(rule.category)
			}
			return rule.replacement
		})
		if len(text) > maxMaskInput {
			return Redacted
		}
	}
	return text
}

// MaskExpressions replaces every match of the expressions with Redacted, under the same bound as
// MaskSecrets. It returns the number of replacements.
func MaskExpressions(text string, expressions []*regexp.Regexp) (string, int) {
	text = cut(text, maxMaskInput)
	replaced := 0
	for _, expression := range expressions {
		text = expression.ReplaceAllStringFunc(text, func(string) string {
			replaced++
			return Redacted
		})
		if len(text) > maxMaskInput {
			return Redacted, replaced
		}
	}
	return text, replaced
}
