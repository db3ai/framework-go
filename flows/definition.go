// Package flows compiles portable, named-step workflow definitions.
package flows

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// Values carries JSON-compatible input, configuration or output by field name.
type Values map[string]any

// Field is a portable field definition. Default uses its raw JSON form to
// preserve the distinction between an omitted default and an explicit null.
type Field struct {
	Type        string          `json:"type"`
	Required    bool            `json:"required,omitempty"`
	Default     json.RawMessage `json:"default,omitempty"`
	Description string          `json:"description,omitempty"`
	Editor      json.RawMessage `json:"editor,omitempty"`
}

// Fields declares the values a flow or block accepts or returns.
type Fields map[string]Field

// Output adds the literal value or template read when the flow completes.
type Output struct {
	Field
	Value any `json:"value,omitempty"`
}

// Step configures one registered block occurrence. Name is the key in JSON.
type Step struct {
	Name   string `json:"-"`
	Type   string `json:"type"`
	Title  string `json:"title,omitempty"`
	Config Values `json:"config,omitempty"`
	Flow   string `json:"flow,omitempty"`
	Attach Values `json:"attach,omitempty"`
}

// Steps preserves source declaration order for simultaneously ready steps.
// The portable JSON representation is keyed by step name.
type Steps []Step

// UnmarshalJSON reads a named object in file order.
func (steps *Steps) UnmarshalJSON(source []byte) error {
	reader := json.NewDecoder(bytes.NewReader(source))
	kind, err := reader.Token()
	if err != nil {
		return err
	}
	if kind != json.Delim('{') {
		return fmt.Errorf("steps must be an object")
	}
	result := make(Steps, 0)
	seen := map[string]int{}
	for reader.More() {
		key, err := reader.Token()
		if err != nil {
			return err
		}
		name := key.(string)
		var step Step
		if err := reader.Decode(&step); err != nil {
			return fmt.Errorf("steps.%s: %w", name, err)
		}
		step.Name = name
		if index, exists := seen[name]; exists {
			result[index] = step
		} else {
			seen[name] = len(result)
			result = append(result, step)
		}
	}
	if _, err := reader.Token(); err != nil {
		return err
	}
	*steps = result
	return nil
}

// MarshalJSON emits the portable named object in the compiled declaration order.
func (steps Steps) MarshalJSON() ([]byte, error) {
	var result bytes.Buffer
	result.WriteByte('{')
	for i, step := range steps {
		if i > 0 {
			result.WriteByte(',')
		}
		name, _ := json.Marshal(step.Name)
		payload, err := json.Marshal(step)
		if err != nil {
			return nil, err
		}
		result.Write(name)
		result.WriteByte(':')
		result.Write(payload)
	}
	result.WriteByte('}')
	return result.Bytes(), nil
}

// Trigger names a host-owned webhook, form, schedule or registered trigger.
type Trigger struct {
	Type   string `json:"type"`
	Config Values `json:"config,omitempty"`
}

// Definition holds the portable version 2 graph. Edges are two-element arrays
// so malformed lengths are rejected by the compiler rather than truncated.
type Definition struct {
	SchemaVersion int                   `json:"schemaVersion"`
	ID            string                `json:"id"`
	Name          string                `json:"name"`
	Title         string                `json:"title,omitempty"`
	Description   string                `json:"description,omitempty"`
	Inputs        Fields                `json:"inputs"`
	Outputs       map[string]Output     `json:"outputs,omitempty"`
	Triggers      map[string]Trigger    `json:"triggers,omitempty"`
	Steps         Steps                 `json:"steps"`
	Edges         [][]string            `json:"edges"`
	Layout        map[string][2]float64 `json:"layout,omitempty"`
}

// Block declares one function, child flow, or trigger available to the compiler.
// Dynamic callbacks resolve metadata from the source settings without running a step.
type Block struct {
	Type        string
	Kind        string
	Name        string
	Description string
	Inputs      Fields
	Config      Fields
	Outputs     Fields
	Exits       []string
	ExitsFor    func(Values) ([]string, error)
	OutputsFor  func(Values) (Fields, error)
	Run         Handler
}

// Issue identifies the source path of a declaration problem.
type Issue struct {
	Path    string
	Message string
}

// DefinitionError collects all validation issues before a flow can execute.
type DefinitionError struct{ Issues []Issue }

// Error returns the first error with its path. Issues retains the full report.
func (failure *DefinitionError) Error() string {
	if len(failure.Issues) == 0 {
		return "invalid flow definition"
	}
	issue := failure.Issues[0]
	return fmt.Sprintf("%s: %s", issue.Path, issue.Message)
}

// add records a validation problem while continuing to check independent steps.
func (failure *DefinitionError) add(path, message string) {
	failure.Issues = append(failure.Issues, Issue{path, message})
}
