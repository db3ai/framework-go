package flows

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var referencePattern = regexp.MustCompile(`\{\{\s*([^{}]+?)\s*\}\}`)
var scheduleTime = regexp.MustCompile(`^([01][0-9]|2[0-3]):[0-5][0-9]$`)

// checkFields verifies the portable types and their authored default values.
func checkFields(fields Fields, path string, failure *DefinitionError) {
	if fields == nil {
		failure.add(path, "value definitions must be an object")
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		field := fields[name]
		at := path + "." + name
		if strings.TrimSpace(name) == "" {
			failure.add(at, "value names cannot be empty")
		}
		switch field.Type {
		case "string", "number", "boolean", "object", "array", "json":
		default:
			failure.add(at+".type", "unsupported flow value type")
			continue
		}
		if field.Default != nil {
			var value any
			if err := json.Unmarshal(field.Default, &value); err != nil || !matchesField(value, field) {
				failure.add(at+".default", "default does not match the declared type")
			}
		}
	}
}

// matchesField checks the declared type after confirming the value is JSON-safe.
func matchesField(value any, field Field) bool {
	switch field.Type {
	case "string":
		_, ok := value.(string)
		return ok
	case "number":
		switch n := value.(type) {
		case float64:
			return !math.IsNaN(n) && !math.IsInf(n, 0)
		case float32:
			return !math.IsNaN(float64(n)) && !math.IsInf(float64(n), 0)
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			return true
		}
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "object":
		_, ok := asObject(value)
		return ok && jsonSafe(value)
	case "array":
		_, ok := value.([]any)
		return ok && jsonSafe(value)
	case "json":
		return jsonSafe(value)
	}
	return false
}

// jsonSafe checks recursive values without invoking application serializers.
func jsonSafe(value any) bool {
	switch value := value.(type) {
	case nil, string, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	case float64, float32:
		return matchesField(value, Field{Type: "number"})
	case []any:
		for _, item := range value {
			if !jsonSafe(item) {
				return false
			}
		}
		return true
	default:
		object, ok := asObject(value)
		if !ok {
			return false
		}
		for _, item := range object {
			if !jsonSafe(item) {
				return false
			}
		}
		return true
	}
}

// asObject accepts objects read from JSON and the public Values map type.
func asObject(value any) (map[string]any, bool) {
	switch value := value.(type) {
	case Values:
		return value, value != nil
	case map[string]any:
		return value, value != nil
	default:
		return nil, false
	}
}

// secretName checks a source reference. Exact form is required in block
// settings so an ordinary object with a secret field remains literal JSON.
func secretName(value any, exact bool) (string, bool) {
	object, isObject := asObject(value)
	name, isString := object["secret"].(string)
	return name, isObject && isString && (!exact || len(object) == 1)
}

// scanTemplates visits templates and reports whether the value contains
// either a reference or a secret. The check works through nested JSON values.
func scanTemplates(value any, reference func(string)) bool {
	if literal, ok := value.(string); ok {
		references := referencePattern.FindAllStringSubmatch(literal, -1)
		for _, match := range references {
			reference(match[1])
		}
		return len(references) > 0
	}
	if _, ok := secretName(value, true); ok {
		return true
	}
	found := false
	if items, ok := value.([]any); ok {
		for _, item := range items {
			found = scanTemplates(item, reference) || found
		}
	} else if fields, ok := asObject(value); ok {
		for _, name := range slices.Sorted(maps.Keys(fields)) {
			found = scanTemplates(fields[name], reference) || found
		}
	}
	return found
}

// hasTemplate lets runtime value checking handle dynamic configuration.
func hasTemplate(value any) bool {
	return scanTemplates(value, func(string) {})
}

// checkReferences verifies that a reference can only read inputs, settings or
// a declared field of an upstream step. A skipped branch resolves at runtime.
func checkReferences(path string, values Values, inputs Fields, steps map[string]*CompiledStep, readable map[string]bool, failure *DefinitionError) {
	for _, name := range slices.Sorted(maps.Keys(values)) {
		at := path + "." + name
		scanTemplates(values[name], func(reference string) {
			parts := strings.SplitN(reference, ".", 3)
			root, field := parts[0], ""
			if len(parts) > 1 {
				field = parts[1]
			}
			step := steps[root]
			switch root {
			case "env":
				if field == "" {
					failure.add(at, "name the environment setting")
				}
			case "input":
				if _, ok := inputs[field]; field != "" && !ok {
					failure.add(at, "flow has no input "+field)
				}
			default:
				switch {
				case step == nil:
					failure.add(at, "no step named "+root)
				case !readable[root]:
					failure.add(at, "step does not run before this expression: "+root)
				default:
					if _, ok := step.Outputs[field]; field != "" && !ok && field != ErrorExit && step.Type != "flow.run" {
						failure.add(at, "step has no output "+field)
					}
				}
			}
		})
	}
}

// checkTriggers validates the built-in trigger metadata without hosting URLs,
// accepting deliveries or reading secret values.
func (compiler *Compiler) checkTriggers(triggers map[string]Trigger, failure *DefinitionError) {
	for _, name := range slices.Sorted(maps.Keys(triggers)) {
		trigger := triggers[name]
		path := "triggers." + name
		if !graphName.MatchString(name) {
			failure.add(path, "invalid trigger name")
		}
		switch trigger.Type {
		case "trigger.webhook":
			if _, ok := secretName(trigger.Config["token"], false); !ok {
				failure.add(path+".config", "a webhook needs a token secret reference")
			}
		case "trigger.form":
			if _, supplied := trigger.Config["turnstileSiteKey"]; supplied {
				if _, ok := secretName(trigger.Config["turnstileSecret"], false); !ok {
					failure.add(path+".config", "Turnstile needs a secret reference")
				}
			}
		case "trigger.schedule":
			every := trigger.Config["every"]
			if every == nil {
				every = "day"
			}
			interval := javascriptText(every)
			if !slices.Contains([]string{"minute", "hour", "day"}, interval) {
				failure.add(path+".config", "every is minute, hour or day")
			}
			if at, supplied := trigger.Config["at"]; supplied {
				if value, ok := at.(string); every != "day" || !ok || !scheduleTime.MatchString(value) {
					failure.add(path+".config", "at is a time of day for a daily schedule")
				}
			}
			if input, supplied := trigger.Config["input"]; supplied {
				if _, ok := asObject(input); !ok {
					failure.add(path+".config", "input is an object of flow input values")
				}
			}
		default:
			if compiler.blocks[trigger.Type].Kind != "trigger" {
				failure.add(path+".type", "type is not registered as a trigger")
			}
		}
	}
}

// javascriptText converts portable values to the string form used by switch
// case labels and schedule declarations in the TypeScript edition.
func javascriptText(value any) string {
	switch value := value.(type) {
	case nil:
		return "null"
	case float64:
		if value == 0 {
			return "0"
		}
		if data, err := json.Marshal(value); err == nil {
			return string(data)
		}
		return strconv.FormatFloat(value, 'g', -1, 64)
	case []any:
		items := make([]string, len(value))
		for index, item := range value {
			if item != nil {
				items[index] = javascriptText(item)
			}
		}
		return strings.Join(items, ",")
	case map[string]any, Values:
		return "[object Object]"
	default:
		return fmt.Sprint(value)
	}
}
