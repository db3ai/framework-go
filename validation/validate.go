package validation

import (
	"maps"
	"math"
	"slices"

	"github.com/db3ai/framework-go/internal/ulid"
	"github.com/db3ai/framework-go/internal/uuid"
)

// Failure describes a rejected field without including submitted data.
type Failure struct {
	Field   string `json:"field"`
	Rule    Name   `json:"rule"`
	Message string `json:"message"`
}

// Result carries the original data and every failed rule. It retains undeclared fields.
type Result struct {
	Data   map[string]any
	Errors []Failure
}

// Valid reports whether all configured checks passed.
func (result Result) Valid() bool { return len(result.Errors) == 0 }

// Error carries the aggregated failures for AssertValid.
type Error struct{ Failures []Failure }

// Error returns a stable message for logs without exposing submitted data.
func (*Error) Error() string { return "Validation failed" }

// Validate checks a decoded JSON object or a map[string]any assembled by the caller.
// Nonobjects count as empty input. Required fields reject absent, null and empty values.
func Validate(data any, rules Rules) Result {
	input, _ := data.(map[string]any)
	if input == nil {
		input = map[string]any{}
	}
	result := Result{Data: input, Errors: make([]Failure, 0)}
	for _, field := range slices.Sorted(maps.Keys(rules)) {
		fieldRules := rules[field]
		value := input[field]
		nullable := slices.ContainsFunc(fieldRules, func(rule Rule) bool { return rule.Name == Nullable })
		for _, rule := range fieldRules {
			switch {
			case rule.Name == Required:
				if empty(value) {
					result.Errors = append(result.Errors, rule.failure(field))
				}
			case rule.Name == Nullable, value == nil, nullable && value == "":
				continue
			default:
				if !rule.passes(value) {
					result.Errors = append(result.Errors, rule.failure(field))
				}
			}
		}
	}
	return result
}

// AssertValid returns the unchanged request data or a structured *Error.
func AssertValid(data any, rules Rules) (map[string]any, error) {
	result := Validate(data, rules)
	if !result.Valid() {
		return nil, &Error{Failures: result.Errors}
	}
	return result.Data, nil
}

// passes evaluates a non-presence rule without modifying the input.
func (rule Rule) passes(value any) bool {
	text, isString := value.(string)
	switch rule.Name {
	case String:
		return isString
	case Number, Integer:
		number, valid := numeric(value)
		return valid && (rule.Name == Number || number == math.Trunc(number))
	case Boolean:
		return booleanLike(value)
	case Email:
		return isString && len(text) <= 254 && emailPattern.MatchString(text)
	case URL:
		return isString && urlLike(text)
	case Array:
		_, valid := arrayLength(value)
		return valid
	case Object:
		_, valid := value.(map[string]any)
		return valid
	case ULID:
		return isString && ulid.ValidText(text)
	case UUID:
		return isString && uuid.ValidText(text)
	case minSize, maxSize:
		number, valid := size(value)
		return valid && rule.compare(number)
	case minLength, maxLength:
		length, valid := valueLength(value)
		return valid && rule.compare(float64(length))
	case oneOf:
		return slices.Contains(rule.choices, ChoiceText(value))
	case regex:
		return isString && rule.pattern != nil && rule.pattern.MatchString(text)
	default:
		return false
	}
}

// compare applies an inclusive bound in the direction specified by the rule.
func (rule Rule) compare(actual float64) bool {
	if rule.Name == minSize || rule.Name == minLength {
		return actual >= rule.limit
	}
	return actual <= rule.limit
}

// failure builds the default public failure or uses the configured message.
func (rule Rule) failure(field string) Failure {
	message := field + " is invalid"
	switch rule.Name {
	case Required:
		message = field + " is required"
	case Email:
		message = field + " must be a valid email address"
	case URL:
		message = field + " must be a valid URL"
	case oneOf:
		message = field + " must be one of the allowed values"
	}
	if rule.message != nil {
		message = *rule.message
	}
	return Failure{Field: field, Rule: rule.Name, Message: message}
}
