package telemetry

import "strings"

// MaskLuhn replaces each number of at least minimum digits that passes the Luhn check, such as a
// payment card number, like Alloy's stage.luhn. A delimiter joins the digits of one number only
// between two digits. One linear pass; the text is cut to the masking bound first. It returns the
// number of replacements.
func MaskLuhn(text string, minimum int, delimiters, replacement string) (string, int) {
	text = cut(text, maxMaskInput)
	if minimum <= 0 {
		return text, 0
	}
	var result strings.Builder
	replaced := 0
	written := 0 // text[:written] is already in result
	for index := 0; index < len(text); {
		if !isDigit(text[index]) {
			index++
			continue
		}
		start, digits, end := index, 0, index
		var even, odd int // the Luhn sums when the last digit is in an odd or an even position
		for index < len(text) {
			character := text[index]
			if isDigit(character) {
				digit := int(character - '0')
				doubled := digit * 2
				if doubled > 9 {
					doubled -= 9
				}
				even, odd = odd+doubled, even+digit
				digits++
				index++
				end = index
				continue
			}
			if index+1 < len(text) && character < 0x80 && strings.IndexByte(delimiters, character) >= 0 && isDigit(text[index+1]) {
				index++
				continue
			}
			break
		}
		if digits >= minimum && odd%10 == 0 {
			if replaced == 0 {
				result.Grow(len(text))
			}
			result.WriteString(text[written:start])
			result.WriteString(replacement)
			written = end
			replaced++
		}
	}
	if replaced == 0 {
		return text, 0
	}
	result.WriteString(text[written:])
	return result.String(), replaced
}

func isDigit(character byte) bool { return character >= '0' && character <= '9' }
