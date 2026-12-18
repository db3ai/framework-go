package flows

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// referenceScope gives one step a lookup over input, completed outputs and
// explicitly provided settings. Skipped predecessors yield null.
type referenceScope struct {
	input   Values
	steps   map[string]StepResult
	env     map[string]string
	setting func(string) string
}

// edgeTaken evaluates one decided dependency in a topological execution.
func (scope referenceScope) edgeTaken(edge Edge) bool {
	result := scope.steps[edge.From]
	return edge.From == "input" ||
		result.Status == "completed" && result.Exit == edge.Exit ||
		result.Status == "failed" && result.Exit == ErrorExit && edge.Exit == ErrorExit
}

// resolveFields evaluates declared settings before applying runtime validation.
func (scope referenceScope) resolveFields(settings Values, fields Fields, path string) (Values, error) {
	values := make(Values, len(fields))
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		value, err := scope.resolve(settings[name], false)
		if err != nil {
			return nil, err
		}
		values[name] = value
	}
	return validateValues(values, fields, path)
}

// resolve preserves the underlying type for whole references and interpolates
// embedded references as text. Public outputs receive redacted secret markers.
func (scope referenceScope) resolve(value any, redact bool) (any, error) {
	if literal, ok := value.(string); ok {
		match := referencePattern.FindStringSubmatchIndex(literal)
		if match != nil && match[0] == 0 && match[1] == len(literal) {
			return scope.lookup(literal[match[2]:match[3]]), nil
		}
		return referencePattern.ReplaceAllStringFunc(literal, func(token string) string {
			path := referencePattern.FindStringSubmatch(token)[1]
			return referenceText(scope.lookup(path))
		}), nil
	}
	if name, ok := secretName(value, true); ok {
		if redact {
			return "[secret " + name + "]", nil
		}
		if secret, _ := scope.environment(name); secret != "" {
			return secret, nil
		}
		return nil, fmt.Errorf("flow secret %q is not set", name)
	}
	if items, ok := value.([]any); ok {
		result := make([]any, len(items))
		for index, item := range items {
			resolved, err := scope.resolve(item, redact)
			if err != nil {
				return nil, err
			}
			result[index] = resolved
		}
		return result, nil
	}
	if fields, ok := asObject(value); ok {
		result := make(Values, len(fields))
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			resolved, err := scope.resolve(fields[name], redact)
			if err != nil {
				return nil, err
			}
			result[name] = resolved
		}
		return result, nil
	}
	return value, nil
}

// lookup reads a dotted path. Environment names use the full suffix as a key.
func (scope referenceScope) lookup(path string) any {
	parts := strings.Split(path, ".")
	root, tail := parts[0], parts[1:]
	var value any
	switch root {
	case "env":
		if setting, exists := scope.environment(strings.Join(tail, ".")); len(tail) > 0 && exists {
			return setting
		}
		return nil
	case "input":
		value = scope.input
	default:
		if output := scope.steps[root].Output; output != nil {
			value = output
		}
	}
	for _, part := range tail {
		if object, ok := asObject(value); ok {
			value = object[part]
		} else if items, ok := value.([]any); ok {
			index, err := strconv.Atoi(part)
			if err != nil || index < 0 || index >= len(items) {
				return nil
			}
			value = items[index]
		} else {
			return nil
		}
	}
	return value
}

// environment reads either the owning worker's setting map or the host lookup.
func (scope referenceScope) environment(name string) (string, bool) {
	if scope.setting != nil && name != "" {
		value := scope.setting(name)
		return value, value != ""
	}
	value, exists := scope.env[name]
	return value, exists
}

// referenceText renders only embedded references. Null contributes no text.
func referenceText(value any) string {
	switch value.(type) {
	case nil:
		return ""
	case []any, Values, map[string]any:
		data, _ := json.Marshal(value)
		if string(data) == "null" {
			return ""
		}
		return string(data)
	default:
		return javascriptText(value)
	}
}
