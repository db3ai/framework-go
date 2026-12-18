// Package validation checks JSON-shaped request data without transforming it.
package validation

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// Name identifies a rule in a structured failure.
type Name string

const (
	Required Name = "required"
	Nullable Name = "nullable"
	String   Name = "string"
	Number   Name = "number"
	Integer  Name = "integer"
	Boolean  Name = "boolean"
	Email    Name = "email"
	URL      Name = "url"
	Array    Name = "array"
	Object   Name = "object"
	ULID     Name = "ulid"
	UUID     Name = "uuid"

	minSize   Name = "min"
	maxSize   Name = "max"
	minLength Name = "minLength"
	maxLength Name = "maxLength"
	oneOf     Name = "in"
	regex     Name = "regex"
)

// Rule describes one check. Use its constructor for a bound, a choice or a pattern.
type Rule struct {
	Name    Name
	limit   float64
	choices []string
	pattern *regexp.Regexp
	message *string
}

// Rules maps request fields to checks in the order they should be applied.
type Rules map[string][]Rule

// Min accepts a number or size at least as large as the bound.
func Min(bound float64) Rule { return Rule{Name: minSize, limit: bound} }

// Max accepts a number or size at most as large as the bound.
func Max(bound float64) Rule { return Rule{Name: maxSize, limit: bound} }

// MinLength sets the inclusive lower bound for an array or UTF-16 string length.
func MinLength(bound int) Rule { return Rule{Name: minLength, limit: float64(bound)} }

// MaxLength sets the inclusive upper bound for an array or UTF-16 string length.
func MaxLength(bound int) Rule { return Rule{Name: maxLength, limit: float64(bound)} }

// In captures the request-contract string representation of each allowed JSON value.
func In(values ...any) Rule {
	choices := make([]string, len(values))
	for i, value := range values {
		choices[i] = ChoiceText(value)
	}
	return Rule{Name: oneOf, choices: choices}
}

// Matches uses a compiled Go regular expression. An absent pattern fails the check.
func Matches(pattern *regexp.Regexp) Rule { return Rule{Name: regex, pattern: pattern} }

// WithMessage returns a rule with an application-owned public message.
func (rule Rule) WithMessage(message string) Rule {
	rule.message = &message
	return rule
}

// Parse compiles a shorthand rule. Invalid configuration returns an error before evaluation.
func Parse(input string) (Rule, error) {
	text, argument, _ := strings.Cut(input, ":")
	name := Name(text)
	switch name {
	case Required, Nullable, String, Number, Integer, Boolean, Email, URL, Array, Object, ULID, UUID:
		return Rule{Name: name}, nil
	case minSize, maxSize:
		bound, valid := numberText(argument)
		if !valid {
			return Rule{}, fmt.Errorf("invalid %s bound", name)
		}
		return Rule{Name: name, limit: bound}, nil
	case minLength, maxLength:
		bound, err := strconv.Atoi(trimText(argument))
		if err != nil || bound < 0 {
			return Rule{}, fmt.Errorf("invalid %s bound", name)
		}
		return Rule{Name: name, limit: float64(bound)}, nil
	case oneOf:
		choices := strings.Split(argument, ",")
		for i, choice := range choices {
			choices[i] = trimText(choice)
		}
		return Rule{Name: name, choices: choices}, nil
	case regex:
		pattern, err := parseRegex(argument)
		return Matches(pattern), err
	default:
		return Rule{}, errors.New("unknown validation rule")
	}
}

// parseRegex recognizes plain patterns and the portable slash-delimited flags.
func parseRegex(input string) (*regexp.Regexp, error) {
	pattern, flags := input, ""
	if afterSlash, found := strings.CutPrefix(input, "/"); found {
		if end := strings.LastIndexByte(afterSlash, '/'); end >= 0 {
			pattern, flags = afterSlash[:end], afterSlash[end+1:]
		}
	}
	seen := make(map[rune]bool, 4)
	for _, flag := range flags {
		if !strings.ContainsRune("imsu", flag) || seen[flag] {
			return nil, errors.New("unsupported or repeated regular expression flag")
		}
		seen[flag] = true
	}
	if goFlags := strings.ReplaceAll(flags, "u", ""); goFlags != "" {
		pattern = "(?" + goFlags + ":" + pattern + ")"
	}
	return regexp.Compile(pattern)
}
