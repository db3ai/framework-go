package db

import (
	"testing"

	"github.com/db3ai/framework-go/validation"
)

// TestModelValidationRules checks that field-owned rules honor the model's writable policy.
func TestModelValidationRules(t *testing.T) {
	model, err := DefineModel(ModelOptions{
		Table: "notes", Primary: "id", Fillable: []string{"title", "private", "stage"},
		Fields: []Field{
			ULID("id", "", true),
			Text("owner", TextOptions{Required: true}),
			Text("title", TextOptions{Required: true, Max: 3}),
			Text("private", TextOptions{Required: true}).Hidden(),
			Text("stage", TextOptions{}).WithValidation(validation.In("draft", "published")),
			Timestamp("createdAt", "created_at", true, CreationTime),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rules := model.ValidationRules()
	if len(rules) != 2 || len(rules["title"]) != 3 || len(rules["stage"]) != 1 {
		t.Fatalf("rules do not follow writable fields: %#v", rules)
	}
	result := validation.Validate(map[string]any{"title": "😀😀", "stage": "pending"}, rules)
	if len(result.Errors) != 2 || result.Errors[0].Rule != "in" || result.Errors[1].Rule != "maxLength" {
		t.Fatalf("rules did not apply field constraints: %#v", result.Errors)
	}
	rules["title"][0] = validation.Rule{Name: validation.Nullable}
	result = validation.Validate(nil, model.ValidationRules())
	if len(result.Errors) != 1 || result.Errors[0].Rule != validation.Required {
		t.Fatalf("editing returned rules changed the model: %#v", result.Errors)
	}
}
