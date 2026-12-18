package ecmascript

import (
	"math"
	"math/big"
	"regexp"
	"strconv"
)

var decimal = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)

// ParseNumber reads finite ECMAScript numeric text. Callers decide how to handle whitespace and absence.
func ParseNumber(value string) (float64, bool) {
	if len(value) > 2 && value[0] == '0' {
		switch value[1] {
		case 'b', 'B':
			return parseRadix(value[2:], 2)
		case 'o', 'O':
			return parseRadix(value[2:], 8)
		case 'x', 'X':
			return parseRadix(value[2:], 16)
		}
	}
	if !decimal.MatchString(value) {
		return 0, false
	}
	result, err := strconv.ParseFloat(value, 64)
	return result, err == nil && !math.IsInf(result, 0)
}

// parseRadix converts an unsigned integer to the nearest finite double.
func parseRadix(digits string, base int) (float64, bool) {
	if digits[0] == '+' || digits[0] == '-' {
		return 0, false
	}
	var value big.Int
	if _, valid := value.SetString(digits, base); !valid {
		return 0, false
	}
	result, _ := value.Float64()
	return result, !math.IsInf(result, 0)
}
