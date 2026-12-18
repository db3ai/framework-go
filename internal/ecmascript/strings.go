// Package ecmascript provides the string semantics shared with the TypeScript edition.
package ecmascript

import "strings"

// TrimSpace applies the same whitespace set as ECMAScript String.trim.
func TrimSpace(value string) string {
	return strings.TrimFunc(value, IsSpace)
}

// UTF16Length counts ECMAScript string code units without allocating an encoded copy.
func UTF16Length(value string) int {
	length := 0
	for _, character := range value {
		length++
		if character > 0xFFFF {
			length++
		}
	}
	return length
}

// UTF16Prefix retains whole Unicode characters within a limit measured in UTF-16 code units.
func UTF16Prefix(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	units := 0
	for index, character := range value {
		units++
		if character > 0xFFFF {
			units++
		}
		if units > limit {
			return value[:index]
		}
	}
	return value
}

// IsSpace identifies the whitespace and line terminators matched by ECMAScript \s.
func IsSpace(character rune) bool {
	return character >= '\t' && character <= '\r' || character >= '\u2000' && character <= '\u200a' ||
		strings.ContainsRune(" \u00a0\u1680\u2028\u2029\u202f\u205f\u3000\ufeff", character)
}
