package db

import (
	"slices"

	"github.com/db3ai/framework-go/validation"
)

// RequestRuleOptions configures request validation separately from public field visibility.
type RequestRuleOptions struct {
	IncludeHidden bool
}

// WithValidation sets the request rules for a custom field without changing its bound field.
func (field Field) WithValidation(rules ...validation.Rule) Field {
	field.requestRules = slices.Clone(rules)
	return field
}

// ValidationRules returns independent rules for the model's visible, request-fillable fields.
// The result can be narrowed or extended for individual request shapes.
func (model *Model) ValidationRules() validation.Rules {
	return model.ValidationRulesWithOptions(RequestRuleOptions{})
}

// ValidationRulesWithOptions can include request-fillable private fields for credential forms.
func (model *Model) ValidationRulesWithOptions(options RequestRuleOptions) validation.Rules {
	rules := make(validation.Rules, len(model.fillable))
	for index := range model.fillable {
		field := model.fields[index]
		if options.IncludeHidden || !field.omitProjection {
			rules[field.Name] = slices.Clone(field.requestRules)
		}
	}
	return rules
}

// presenceRule shares the required and optional scalar request policy across field definitions.
func presenceRule(required bool) validation.Rule {
	if required {
		return validation.Rule{Name: validation.Required}
	}
	return validation.Rule{Name: validation.Nullable}
}
