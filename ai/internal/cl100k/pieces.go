package cl100k

import "unicode/utf8"

// SpaceClass is the ECMAScript whitespace set written for use inside a regular-expression class.
const SpaceClass = `\x{9}-\x{d}\x{20}\x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}`

// IsSpace reports the exact ECMAScript whitespace and line terminator class.
func IsSpace(character rune) bool {
	switch character {
	case ' ', '\u00a0', '\u1680', '\u2028', '\u2029', '\u202f', '\u205f', '\u3000', '\ufeff':
		return true
	default:
		return character >= '\t' && character <= '\r' || character >= '\u2000' && character <= '\u200a'
	}
}

// pieceEnd scans the pinned cl100k_base regex alternatives in their original order.
func (state vocabulary) pieceEnd(text string) int {
	first, size := utf8.DecodeRuneInString(text)
	if first == '\'' {
		if length := contraction(text); length > 0 {
			return length
		}
	}
	kind := state.category(first)
	second, secondSize := utf8.DecodeRuneInString(text[size:])
	if kind == 'L' || kind == 0 && first != '\r' && first != '\n' && state.category(second) == 'L' {
		end := size
		for end < len(text) {
			character, width := utf8.DecodeRuneInString(text[end:])
			if state.category(character) != 'L' {
				break
			}
			end += width
		}
		return end
	}
	if kind == 'N' {
		end := size
		for count := 1; end < len(text) && count < 3; count++ {
			character, width := utf8.DecodeRuneInString(text[end:])
			if state.category(character) != 'N' {
				break
			}
			end += width
		}
		return end
	}
	if !IsSpace(first) || first == ' ' && secondSize != 0 && !IsSpace(second) && state.category(second) == 0 {
		end := size
		for end < len(text) {
			character, width := utf8.DecodeRuneInString(text[end:])
			if IsSpace(character) || state.category(character) != 0 {
				break
			}
			end += width
		}
		for end < len(text) && (text[end] == '\r' || text[end] == '\n') {
			end++
		}
		return end
	}
	end, previous, line := 0, 0, 0
	for end < len(text) {
		character, width := utf8.DecodeRuneInString(text[end:])
		if !IsSpace(character) {
			break
		}
		previous, end = end, end+width
		if character == '\r' || character == '\n' {
			line = end
		}
	}
	if line > 0 {
		return line
	}
	if end < len(text) && previous > 0 {
		return previous
	}
	return end
}

// contraction matches only the explicit ASCII case variants in the pinned expression.
func contraction(text string) int {
	if len(text) < 2 {
		return 0
	}
	switch first := text[1] | 0x20; first {
	case 's', 't', 'm', 'd':
		return 2
	case 'r', 'v', 'l':
		if len(text) > 2 {
			second := text[2] | 0x20
			if first == 'l' && second == 'l' || first != 'l' && second == 'e' {
				return 3
			}
		}
	}
	return 0
}
