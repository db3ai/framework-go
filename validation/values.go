package validation

import (
	"encoding/json"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/internal/browserurl"
	"github.com/db3ai/framework-go/internal/ecmascript"
)

var emailPattern = regexp.MustCompile("^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+$")

// empty implements required-field semantics without trimming text.
func empty(value any) bool {
	length, array := arrayLength(value)
	return value == nil || value == "" || (array && length == 0)
}

// trimText uses ECMAScript trim characters for form spellings and numeric text.
func trimText(text string) string {
	return ecmascript.TrimSpace(text)
}

// numeric compares finite numbers without replacing the caller's representation.
func numeric(input any) (float64, bool) {
	if text, ok := input.(string); ok {
		return numberText(text)
	}
	return nativeNumber(input)
}

// nativeNumber recognizes decoded JSON numbers and native Go numeric values.
func nativeNumber(input any) (float64, bool) {
	var number float64
	if value, ok := input.(json.Number); ok {
		parsed, err := value.Float64()
		return parsed, err == nil && !math.IsInf(parsed, 0) && !math.IsNaN(parsed)
	}
	value := reflect.ValueOf(input)
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number = float64(value.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		number = float64(value.Uint())
	case reflect.Float32, reflect.Float64:
		number = value.Float()
	default:
		return 0, false
	}
	return number, !math.IsInf(number, 0) && !math.IsNaN(number)
}

// numberText accepts finite decimal and unsigned radix literals from form data.
func numberText(input string) (float64, bool) {
	return ecmascript.ParseNumber(trimText(input))
}

// booleanLike accepts booleans and their numeric or text form spellings.
func booleanLike(input any) bool {
	switch value := input.(type) {
	case bool:
		return true
	case string:
		switch strings.ToLower(trimText(value)) {
		case "true", "false", "1", "0", "yes", "no", "on", "off":
			return true
		}
	}
	number, valid := nativeNumber(input)
	return valid && (number == 0 || number == 1)
}

// urlLike recognizes syntactic HTTP or HTTPS addresses with a dotted hostname.
func urlLike(input string) bool {
	address, err := browserurl.ParseForm(input, "https://")
	return err == nil && (address.Scheme() == "http" || address.Scheme() == "https") &&
		strings.Contains(address.Hostname(), ".")
}

// size compares numeric input first, then falls back to an array or string length.
func size(value any) (float64, bool) {
	if number, valid := numeric(value); valid {
		return number, true
	}
	length, valid := valueLength(value)
	return float64(length), valid
}

// valueLength counts array elements or UTF-16 code units in text.
func valueLength(value any) (int, bool) {
	if text, ok := value.(string); ok {
		return ecmascript.UTF16Length(text), true
	}
	return arrayLength(value)
}

// arrayLength accepts decoded JSON arrays and native Go slices and arrays.
func arrayLength(value any) (int, bool) {
	array := reflect.ValueOf(value)
	if array.Kind() == reflect.Slice || array.Kind() == reflect.Array {
		return array.Len(), true
	}
	return 0, false
}

// ChoiceText returns the string used to compare a JSON value with choice tokens.
func ChoiceText(value any) string {
	switch value := value.(type) {
	case nil:
		return "null"
	case string:
		return value
	case bool:
		return strconv.FormatBool(value)
	}
	if number, valid := nativeNumber(value); valid {
		if number == 0 {
			return "0"
		}
		text, _ := json.Marshal(number)
		return string(text)
	}
	if length, array := arrayLength(value); array {
		items := make([]string, length)
		elements := reflect.ValueOf(value)
		for index := range items {
			if item := elements.Index(index).Interface(); item != nil {
				items[index] = ChoiceText(item)
			}
		}
		return strings.Join(items, ",")
	}
	return "[object Object]"
}
