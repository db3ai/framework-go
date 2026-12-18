package ai

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

var (
	agentFileName    = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
	agentContextName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	agentTemplate    = regexp.MustCompile(`\{\{` + agentWhitespace + `*context\.([A-Za-z_][A-Za-z0-9_]*)` + agentWhitespace + `*\}\}`)
)

const agentWhitespace = `[\s\x0B\x{00A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FEFF}]`
const maxDefinedAgentTurns = 100

// AgentDefinition describes a version 1 agent from db3/agents/<name>/agent.json.
type AgentDefinition struct {
	Version         int                  `json:"version"`
	Name            string               `json:"name"`
	Title           *string              `json:"title,omitempty"`
	Description     *string              `json:"description,omitempty"`
	Model           *string              `json:"model,omitempty"`
	MaxTurns        *int                 `json:"maxTurns,omitempty"`
	ReasoningEffort *string              `json:"reasoningEffort,omitempty"`
	Context         []AgentContextField  `json:"context"`
	Tools           []AgentToolReference `json:"tools"`
}

// AgentToolReference names an application-owned tool.
type AgentToolReference struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// ParseAgentDefinition checks exact version 1 field names, types and constraints.
func ParseAgentDefinition(data []byte) (AgentDefinition, error) {
	var input struct {
		Version         float64           `json:"version"`
		Name            string            `json:"name"`
		Title           *string           `json:"title"`
		Description     *string           `json:"description"`
		Model           *string           `json:"model"`
		MaxTurns        *float64          `json:"maxTurns"`
		ReasoningEffort *string           `json:"reasoningEffort"`
		Context         []json.RawMessage `json:"context"`
		Tools           []json.RawMessage `json:"tools"`
	}
	if err := decodeAgentObject(data, &input, "version", "name", "title", "description", "model", "maxTurns", "reasoningEffort", "context", "tools"); err != nil {
		return AgentDefinition{}, err
	}
	if input.Version != 1 || !agentFileName.MatchString(input.Name) ||
		!agentTextBound(input.Title, 120) || !agentTextBound(input.Description, 1000) || !agentTextBound(input.Model, 120) ||
		input.ReasoningEffort != nil && !validReasoningEffort(*input.ReasoningEffort) {
		return AgentDefinition{}, errors.New("invalid version 1 agent definition")
	}
	definition := AgentDefinition{
		Version: 1, Name: input.Name, Title: input.Title, Description: input.Description, Model: input.Model, ReasoningEffort: input.ReasoningEffort,
		Context: make([]AgentContextField, 0, len(input.Context)), Tools: make([]AgentToolReference, 0, len(input.Tools)),
	}
	if input.MaxTurns != nil {
		turns := *input.MaxTurns
		if turns < 1 || turns > maxDefinedAgentTurns || math.Trunc(turns) != turns {
			return AgentDefinition{}, errors.New("maxTurns must be an integer from 1 to 100")
		}
		value := int(turns)
		definition.MaxTurns = &value
	}
	seen := make(map[string]bool, len(input.Context))
	for _, raw := range input.Context {
		var field AgentContextField
		if err := decodeAgentObject(raw, &field, "name", "description", "browser"); err != nil {
			return AgentDefinition{}, err
		}
		if !agentContextName.MatchString(field.Name) || !agentTextBound(field.Description, 500) || seen[field.Name] {
			return AgentDefinition{}, errors.New("agent context fields require unique names and bounded descriptions")
		}
		seen[field.Name] = true
		definition.Context = append(definition.Context, field)
	}
	for _, raw := range input.Tools {
		var tool AgentToolReference
		if err := decodeAgentObject(raw, &tool, "kind", "name"); err != nil {
			return AgentDefinition{}, err
		}
		if tool.Kind != "function" || tool.Name == "" || len(utf16.Encode([]rune(tool.Name))) > 64 {
			return AgentDefinition{}, errors.New("agent tool references require a function name")
		}
		definition.Tools = append(definition.Tools, tool)
	}
	return definition, nil
}

// decodeAgentObject rejects unknown, mis-cased and null fields before native decoding.
func decodeAgentObject(data []byte, out any, names ...string) error {
	var fields map[string]json.RawMessage
	if !utf8.Valid(data) || json.Unmarshal(data, &fields) != nil || fields == nil {
		return errors.New("agent definition requires a JSON object")
	}
	for name, value := range fields {
		if !slices.Contains(names, name) || string(value) == "null" {
			return fmt.Errorf("invalid agent definition field %q", name)
		}
	}
	return json.Unmarshal(data, out)
}

// agentTextBound counts the UTF-16 units used in the TypeScript validation contract.
func agentTextBound(value *string, limit int) bool {
	return value == nil || len(utf16.Encode([]rune(*value))) <= limit
}

// validReasoningEffort accepts the version 1 model-effort vocabulary.
func validReasoningEffort(value string) bool {
	return slices.Contains([]string{"none", "minimal", "low", "medium", "high", "xhigh"}, value)
}

// RenderAgentInstructions fills context placeholders from application-supplied JSON values.
func RenderAgentInstructions(instructions string, values map[string]any) string {
	return agentTemplate.ReplaceAllStringFunc(instructions, func(token string) string {
		key := agentTemplate.FindStringSubmatch(token)[1]
		value := values[key]
		if value == nil {
			return ""
		}
		if fields, ok := value.(map[string]any); ok {
			if id, found := fields["id"]; found {
				return agentStringValue(id)
			}
		}
		if text, ok := value.(string); ok {
			return text
		}
		var output strings.Builder
		encoder := json.NewEncoder(&output)
		encoder.SetEscapeHTML(false)
		if encoder.Encode(value) != nil {
			return ""
		}
		return strings.TrimSuffix(output.String(), "\n")
	})
}

// agentStringValue applies the platform's string conversion to a JSON reference ID.
func agentStringValue(value any) string {
	switch item := value.(type) {
	case nil:
		return "null"
	case map[string]any:
		return "[object Object]"
	case []any:
		parts := make([]string, len(item))
		for index, child := range item {
			if child != nil {
				parts[index] = agentStringValue(child)
			}
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprint(item)
	}
}
