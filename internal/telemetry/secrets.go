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
	prefix string
	// literals, when set, are fixed parts of which one must appear, with its case, for the pattern
	// to be tried.
	literals []string
	// words, when set, are parts of which one must appear, in any ASCII case, for the pattern to be
	// tried. A text with a character outside ASCII is always tried: a case-insensitive expression
	// also matches Unicode case variants, such as the long s of "paſsword".
	words       []string
	pattern     *regexp.Regexp
	replacement string
}

// Go's regexp is an RE2 engine: linear time on any input. The provider tokens are the prevalent
// ones of Alloy's Gitleaks rules, with their fixed prefixes.
var secretPatterns = []detector{
	{CategoryPrivateKey, "PRIVATE KEY", nil, nil, regexp.MustCompile(`-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?s:.*?)(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`), Redacted},
	{CategoryProviderToken, "", providerLiterals, nil, regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b` +
		`|\bgh[pousr]_[A-Za-z0-9]{20,}|\bgithub_pat_[A-Za-z0-9_]{22,}` +
		`|\b(?:glpat|glrt|gldt|glptt)-[A-Za-z0-9_-]{20,}|\bGR1348941[A-Za-z0-9_-]{20,}` +
		`|\bxox[abeoprs]-[A-Za-z0-9-]{10,}|\bxapp-[0-9]-[A-Za-z0-9-]{10,}` +
		`|\bnpm_[A-Za-z0-9]{36}\b|\bpypi-AgEIcHlwaS5vcmc[A-Za-z0-9_-]{50,}` +
		`|\bAIza[0-9A-Za-z_-]{35}\b|\bya29\.[0-9A-Za-z_-]{20,}` +
		`|\b[rs]k_live_[0-9A-Za-z]{24,}|\bSG\.[0-9A-Za-z_-]{22}\.[0-9A-Za-z_-]{43}\b` +
		`|\bdop_v1_[a-f0-9]{64}\b|\bhvs\.[A-Za-z0-9_-]{24,}`), Redacted},
	{CategoryWebhook, "://", nil, nil, regexp.MustCompile(`(?i)https?://(?:hooks\.slack\.com/(?:services|workflows)/|discord(?:app)?\.com/api/webhooks/|[a-z0-9.-]+\.webhook\.office\.com/)[^\s"'<>]+`), Redacted},
	{CategoryJWT, "eyJ", nil, nil, regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]*)?`), Redacted},
	{CategoryAuthorization, "", nil, []string{"bearer", "basic"}, regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[^\s,;"']+`), Redacted},
	// user:password@host in a URL or a connection string.
	{CategoryConnectionString, "://", nil, nil, regexp.MustCompile(`://[^\s/@]*@`), "://" + Redacted + "@"},
	// DB_PASSWORD=x, "apiKey": "x y", token: x. A value that opens an object or a list is
	// redacted to the end of the text: its end cannot be found safely with an expression.
	{CategoryAssignment, "", nil, sensitiveParts, regexp.MustCompile(`(?i)[a-z0-9_.-]*(?:` + sensitiveWords + `)[a-z0-9_.-]*["']?\s*[:=]\s*` +
		`(?:"(?:\\.|[^"\\])*"?|'(?:\\.|[^'\\])*'?|[\[{](?s:.*)|[^\s,;]+)`), Redacted},
	{CategoryEmail, "@", nil, nil, regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`), "[EMAIL]"},
}

// MaskSecrets masks the credentials and e-mail addresses of a cleaned text, cut to the masking
// bound first. count, when not nil, receives the category of every replacement. If a replacement
// ever made the text grow past the bound, the whole text is replaced, so that no part of it is
// left unscanned.
func MaskSecrets(text string, count func(category string)) string {
	text = cut(text, maxMaskInput)
	for index, rule := range secretPatterns {
		if !mayMatch(index, text) {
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

// ReplaceLiteral replaces every match of expression with value, under the same bound as
// MaskSecrets. A replacement that would grow the text beyond the bound stops writing and returns
// Redacted, so that a short text with many matches never builds a large string.
func ReplaceLiteral(text string, expression *regexp.Regexp, value string) string {
	text = cut(text, maxMaskInput)
	length, exceeded := len(text), false
	replaced := expression.ReplaceAllStringFunc(text, func(match string) string {
		length += len(value) - len(match)
		if exceeded || length > maxMaskInput {
			exceeded = true
			return ""
		}
		return value
	})
	if exceeded {
		return Redacted
	}
	return replaced
}

// providerLiterals are the fixed starts of the provider tokens: a text without any of them cannot
// match the provider expression.
var providerLiterals = []string{"AKIA", "ASIA", "ghp_", "gho_", "ghu_", "ghs_", "ghr_", "github_pat_",
	"glpat-", "glrt-", "gldt-", "glptt-", "GR1348941", "xox", "xapp-", "npm_", "pypi-", "AIza", "ya29.",
	"k_live_", "SG.", "dop_v1_", "hvs."}

// sensitiveParts are the parts of sensitiveWords of which one is in every match of it, in ASCII.
var sensitiveParts = []string{"bearer", "token", "secret", "passw", "pwd", "authorization", "sig",
	"credential", "apikey", "api_key", "api-key", "api key", "accesskey", "access_key", "access-key",
	"access key", "accountkey", "account_key", "account-key", "account key", "privatekey", "private_key",
	"private-key", "private key"}

// detectorSets index the literals and words of each detector of secretPatterns, at its position,
// for one pass over the text.
var detectorSets = make([]struct{ literals, words *LiteralSet }, len(secretPatterns))

func init() {
	for index, rule := range secretPatterns {
		if len(rule.literals) > 0 {
			detectorSets[index].literals = NewLiteralSet(false, rule.literals...)
		}
		if len(rule.words) > 0 {
			detectorSets[index].words = NewLiteralSet(true, rule.words...)
		}
	}
}

// mayMatch is a cheap check that skips the pattern at index when it cannot match the text. It never
// skips a text the pattern can match: the expression still decides.
func mayMatch(index int, text string) bool {
	rule, sets := secretPatterns[index], detectorSets[index]
	if rule.prefix != "" && !strings.Contains(text, rule.prefix) {
		return false
	}
	if sets.literals != nil && !ContainsAny(sets.literals, text) {
		return false
	}
	return sets.words == nil || ContainsAny(sets.words, text)
}
