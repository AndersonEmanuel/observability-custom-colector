package telemetry

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// maxMaskInput bounds the masking work; Kubernetes itself caps event messages at 1 KiB.
const maxMaskInput = 16 * 1024

// escapeSequence matches terminal strings, as Alloy's stage.decolorize does: operating system
// commands (a window title, a hyperlink) up to a bounded length, CSI sequences such as colors, in
// their 7-bit and C1 forms, and the other two-character escapes.
var escapeSequence = regexp.MustCompile(`(?:\x1b\]|\x{9d})[^\x07\x1b\x{9c}]{0,256}(?:\x07|\x1b\\|\x{9c})?` +
	`|(?:\x1b\[|\x{9b})[0-?]*[ -/]*[@-~]|\x1b[ -/]*[@-~]`)

// CleanLog cuts a log text to the masking bound, removes terminal escape sequences, control and
// bidirectional characters (tabs and line breaks stay) and repairs invalid UTF-8. It runs before any
// field is extracted, so that colors cannot hide a level or a key.
func CleanLog(message string) string {
	message = cut(message, maxMaskInput)
	// Every escape sequence starts with ESC or a C1 introducer (U+009B, U+009D, encoded with the
	// byte 0xC2): a text without them has none, and the expression is skipped.
	if strings.IndexByte(message, 0x1b) >= 0 || strings.IndexByte(message, 0xc2) >= 0 {
		message = escapeSequence.ReplaceAllLiteralString(message, "")
	}
	return clean(message, true)
}

// MaskLog normalizes a cleaned log text to NFC and masks it with MaskSecrets.
func MaskLog(text string, count func(category string)) string {
	return MaskSecrets(norm.NFC.String(text), count)
}

// SanitizeMessage is SanitizeText with the envelope's limit for an event message.
func SanitizeMessage(message string) string { return SanitizeText(message, MaxMessage) }

// SanitizeText removes control and bidirectional characters, masks common credentials and e-mail
// addresses, and cuts the text to limit bytes of UTF-8.
func SanitizeText(message string, limit int) string {
	return cut(MaskLog(CleanLog(message), nil), limit)
}

// CleanText is SanitizeText without the masking, for a text that a later step masks: it is cut to
// the masking bound and to limit bytes.
func CleanText(message string, limit int) string {
	return cut(cut(CleanLog(message), maxMaskInput), limit)
}

// SanitizeLabel cleans a short single-line value, such as a termination reason.
func SanitizeLabel(value string, limit int) string {
	return cut(clean(cut(value, maxMaskInput), false), limit)
}

func clean(text string, multiline bool) string {
	if printableASCII(text, multiline) {
		return text // nothing to remove or repair: the usual line
	}
	return strings.Map(func(character rune) rune {
		if multiline && (character == '\t' || character == '\n' || character == '\r') {
			return character
		}
		if unicode.IsControl(character) || unicode.Is(unicode.Bidi_Control, character) {
			return -1
		}
		return character
	}, strings.ToValidUTF8(text, "�"))
}

// cut keeps at most limit bytes without splitting a character.
func cut(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

// printableASCII reports whether text has only printable ASCII, and tabs and line breaks when
// multiline: clean would return it unchanged.
func printableASCII(text string, multiline bool) bool {
	for index := 0; index < len(text); index++ {
		character := text[index]
		if character >= 0x20 && character < 0x7f {
			continue
		}
		if multiline && (character == '\t' || character == '\n' || character == '\r') {
			continue
		}
		return false
	}
	return true
}
