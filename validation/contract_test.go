package validation

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// TestRequestValidationContract checks the same input and public failures as the other editions.
func TestRequestValidationContract(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared contract directory")
	}
	contents, err := os.ReadFile(filepath.Join(root, "fixtures", "request-validation-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version int
		Cases   []struct {
			ID     string
			Data   any
			Rules  map[string][]json.RawMessage
			Errors []Failure
		}
	}
	if err := json.Unmarshal(contents, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("read request validation fixture version %d: %v", fixture.Version, err)
	}
	for _, scenario := range fixture.Cases {
		t.Run(scenario.ID, func(t *testing.T) {
			rules := make(Rules, len(scenario.Rules))
			for field, declarations := range scenario.Rules {
				for _, declaration := range declarations {
					rules[field] = append(rules[field], readContractRule(t, declaration))
				}
			}
			result := Validate(scenario.Data, rules)
			want, _ := scenario.Data.(map[string]any)
			if want == nil {
				want = map[string]any{}
			}
			if result.Valid() != (len(scenario.Errors) == 0) || !reflect.DeepEqual(result.Errors, scenario.Errors) || !reflect.DeepEqual(result.Data, want) {
				t.Fatalf("validation result = %#v, want errors %#v and unchanged input", result, scenario.Errors)
			}
			accepted, err := AssertValid(scenario.Data, rules)
			if result.Valid() {
				if err != nil || !reflect.DeepEqual(accepted, want) {
					t.Fatalf("asserted data = %#v, %v", accepted, err)
				}
			} else {
				var failure *Error
				if !errors.As(err, &failure) || !reflect.DeepEqual(failure.Failures, scenario.Errors) || accepted != nil {
					t.Fatalf("asserted invalid data = %#v, %v", accepted, err)
				}
			}
		})
	}
}

// readContractRule loads either a shorthand or typed rule declaration from the fixture.
func readContractRule(t *testing.T, encoded json.RawMessage) Rule {
	t.Helper()
	var declaration struct {
		Use     string
		Choices []any
		Message *string
	}
	switch {
	case bytes.HasPrefix(encoded, []byte{'"'}):
		if err := json.Unmarshal(encoded, &declaration.Use); err != nil {
			t.Fatal(err)
		}
	default:
		if err := json.Unmarshal(encoded, &declaration); err != nil {
			t.Fatal(err)
		}
	}
	var rule Rule
	if declaration.Choices != nil {
		rule = In(declaration.Choices...)
	} else {
		parsed, err := Parse(declaration.Use)
		if err != nil {
			t.Fatal(err)
		}
		rule = parsed
	}
	if declaration.Message != nil {
		rule = rule.WithMessage(*declaration.Message)
	}
	return rule
}

// TestInvalidRuleConfiguration proves malformed rules are detected at setup time.
func TestInvalidRuleConfiguration(t *testing.T) {
	for _, rule := range []string{"unknown", "min:NaN", "max:0x-1", "minLength:", "maxLength:-1", "regex:[", "regex:/value/g", "regex:/value/ii"} {
		if _, err := Parse(rule); err == nil {
			t.Errorf("parsed invalid rule %q", rule)
		}
	}
}
