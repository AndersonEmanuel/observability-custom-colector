package telemetry

import "strings"

// LiteralSet finds whether any of a few fixed strings appears in a text, in one pass over it. It
// is the cheap check before an expression: it never decides a match, only that one is impossible.
type LiteralSet struct {
	fold    bool
	byFirst [256][]string
}

// NewLiteralSet indexes the literals by their first byte. With fold, they match in any ASCII case,
// and a text with a byte outside ASCII is always reported as containing them: a case-insensitive
// expression also matches Unicode case variants, such as the long s of "paſsword".
func NewLiteralSet(fold bool, literals ...string) *LiteralSet {
	set := &LiteralSet{fold: fold}
	for _, literal := range literals {
		if literal == "" {
			continue
		}
		if fold {
			literal = strings.ToLower(literal)
			set.byFirst[upperASCII(literal[0])] = append(set.byFirst[upperASCII(literal[0])], literal)
		}
		set.byFirst[literal[0]] = append(set.byFirst[literal[0]], literal)
	}
	return set
}

// ContainsAny reports whether text may contain one of the literals of set.
func ContainsAny[Text ~string | ~[]byte](set *LiteralSet, text Text) bool {
	for index := 0; index < len(text); index++ {
		first := text[index]
		if set.fold && first >= 0x80 {
			return true
		}
		for _, literal := range set.byFirst[first] {
			if hasPrefixAt(text, index, literal, set.fold) {
				return true
			}
		}
	}
	return false
}

func hasPrefixAt[Text ~string | ~[]byte](text Text, index int, literal string, fold bool) bool {
	if len(text)-index < len(literal) {
		return false
	}
	for offset := 0; offset < len(literal); offset++ {
		character := text[index+offset]
		if fold {
			character = lowerASCII(character)
		}
		if character != literal[offset] {
			return false
		}
	}
	return true
}

func lowerASCII(character byte) byte {
	if 'A' <= character && character <= 'Z' {
		return character + 'a' - 'A'
	}
	return character
}

func upperASCII(character byte) byte {
	if 'a' <= character && character <= 'z' {
		return character - ('a' - 'A')
	}
	return character
}
