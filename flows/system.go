package flows

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

const otherExit = "other"

// systemBlocks declares the v2 control and child-flow contracts known to the
// source compiler. Execution support belongs to the workflow runtime.
func systemBlocks() []Block {
	return []Block{
		{
			Type: "control.switch", Name: "Switch", Inputs: Fields{"value": {Type: "json"}},
			Config: Fields{"cases": {Type: "array", Required: true}}, Outputs: Fields{"value": {Type: "json"}},
			ExitsFor: switchExits, Run: runSwitch,
		},
		{
			Type: "control.if", Name: "If", Inputs: Fields{"value": {Type: "json"}, "compare": {Type: "json"}},
			Config: Fields{"test": {Type: "string", Default: []byte(`"is-true"`)}}, Outputs: Fields{"value": {Type: "json"}},
			Exits: []string{"yes", "no"}, Run: runIf,
		},
		{Type: "flow.run", Kind: "flow", Name: "Run flow", Inputs: Fields{}, Outputs: Fields{}},
		{Type: "flow.start", Kind: "flow", Name: "Start flow", Inputs: Fields{}, Outputs: Fields{"runId": {Type: "string", Required: true}}},
	}
}

// switchExits derives the edge names from statically declared cases.
func switchExits(config Values) ([]string, error) {
	cases, ok := config["cases"].([]any)
	if !ok || len(cases) == 0 {
		return nil, fmt.Errorf("a switch needs at least one case")
	}
	exits := make([]string, 0, len(cases)+1)
	for _, value := range cases {
		exits = append(exits, javascriptText(value))
	}
	if slices.Contains(exits, otherExit) {
		return nil, fmt.Errorf("other is reserved for unmatched cases")
	}
	return append(exits, otherExit), nil
}

// runSwitch takes the matching exit or the explicit other branch.
func runSwitch(_ context.Context, input, config Values) (BlockResult, error) {
	value := input["value"]
	selected := otherExit
	if value != nil {
		text := javascriptText(value)
		for _, label := range config["cases"].([]any) {
			if javascriptText(label) == text {
				selected = text
				break
			}
		}
	}
	return BlockResult{Exit: selected, Output: Values{"value": value}}, nil
}

// runIf applies one of the portable predicates to already validated JSON values.
func runIf(_ context.Context, input, config Values) (BlockResult, error) {
	value, compare := input["value"], input["compare"]
	var match bool
	switch config["test"] {
	case "equals":
		match = jsonEqual(value, compare)
	case "not-equals":
		match = !jsonEqual(value, compare)
	case "contains":
		if items, ok := value.([]any); ok {
			match = slices.ContainsFunc(items, func(item any) bool { return jsonEqual(item, compare) })
		} else {
			match = strings.Contains(nonNullText(value), nonNullText(compare))
		}
	case "greater-than":
		match = asNumber(value) > asNumber(compare)
	case "less-than":
		match = asNumber(value) < asNumber(compare)
	case "is-empty":
		switch value := value.(type) {
		case nil:
			match = true
		case string:
			match = value == ""
		case []any:
			match = len(value) == 0
		case map[string]any:
			match = len(value) == 0
		}
	case "is-true":
		match = value == true || value == "true" || value == float64(1)
	default:
		return BlockResult{}, &StepError{Message: "Unknown control.if test."}
	}
	selected := "no"
	if match {
		selected = "yes"
	}
	return BlockResult{Exit: selected, Output: Values{"value": value}}, nil
}

// jsonEqual compares validated JSON values using their native canonical encoding.
func jsonEqual(a, b any) bool {
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return bytes.Equal(left, right)
}

// nonNullText represents a null value as empty text for the contains predicate.
func nonNullText(value any) string {
	if value == nil {
		return ""
	}
	return javascriptText(value)
}

// asNumber handles JSON scalar coercion and returns NaN when conversion fails.
func asNumber(value any) float64 {
	switch value {
	case nil, false:
		return 0
	case true:
		return 1
	}
	text := strings.TrimSpace(javascriptText(value))
	if text == "" {
		return 0
	}
	if len(text) > 2 && text[0] == '0' {
		var radix int
		switch text[1] {
		case 'x', 'X':
			radix = 16
		case 'o', 'O':
			radix = 8
		case 'b', 'B':
			radix = 2
		}
		if radix != 0 {
			var number float64
			for _, character := range text[2:] {
				digit := strings.IndexRune("0123456789abcdef", unicode.ToLower(character))
				if digit < 0 || digit >= radix {
					return math.NaN()
				}
				number = number*float64(radix) + float64(digit)
			}
			return number
		}
	}
	// ParseFloat also accepts Go-specific underscores and signed hex floats.
	if strings.ContainsAny(text, "_xX") {
		return math.NaN()
	}
	number, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return math.NaN()
	}
	return number
}
