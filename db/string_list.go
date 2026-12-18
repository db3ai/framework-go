package db

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

// StringListOptions declares a JSON-backed list and its request and storage policy.
type StringListOptions struct {
	Column   string
	Required bool
	// MaxItems sets an inclusive count. Nil leaves the list uncapped.
	MaxItems *int
	// RejectOverflow reports a model validation error instead of truncating on assignment.
	RejectOverflow bool
	// Default supplies the decoded list displayed on new records or SQL NULL.
	Default []string
	// DefaultFactory supplies an independent default when Default is absent.
	DefaultFactory func() []string
}

type stringListDefinition struct {
	name           string
	required       bool
	maxItems       *int
	rejectOverflow bool
	defaultList    func() []string
}

// StringList stores normalized tags as a native JSON column and publishes list request rules.
func StringList(name string, options StringListOptions) Field {
	definition := stringListDefinition{
		name: name, required: options.Required, rejectOverflow: options.RejectOverflow,
		defaultList: options.DefaultFactory,
	}
	if options.Default != nil {
		items := slices.Clone(options.Default)
		definition.defaultList = func() []string { return items }
	}
	if definition.defaultList == nil {
		definition.defaultList = func() []string { return []string{} }
	}
	rules := []validation.Rule{presenceRule(options.Required), {Name: validation.Array}}
	if options.MaxItems != nil {
		maximum := *options.MaxItems
		definition.maxItems = &maximum
		rules = append(rules, validation.Max(float64(maximum)))
	}
	return Field{
		Name: name, Column: options.Column,
		Storage:  migrations.SchemaColumn{SQLType: "json", Nullable: !options.Required},
		Settings: FieldSetting{Type: FieldSettingJSON},
		Bind:     func() BoundField { return &stringListValue{definition: &definition} },
		Default:  func() (any, error) { return configuredStringList(slices.Clone(definition.defaultList())), nil },
		Filter: func(input any) (driver.Value, error) {
			items, err := definition.parse(input)
			if err != nil {
				return nil, err
			}
			return encodeStringList(items), nil
		},
	}.WithValidation(rules...)
}

// parse applies the same input conversion for assignments and field-aware predicates.
func (definition *stringListDefinition) parse(input any) ([]string, error) {
	var values []any
	switch value := input.(type) {
	case string:
		text := ecmascript.TrimSpace(value)
		if strings.HasPrefix(text, "[") {
			decoded, err := definition.decode(text)
			if err != nil {
				return nil, err
			}
			values, _ = decoded.([]any)
		} else {
			for _, item := range strings.FieldsFunc(text, func(character rune) bool { return character == '\n' || character == ',' }) {
				values = append(values, item)
			}
		}
	case json.RawMessage:
		return definition.parse(string(value))
	case []byte:
		return definition.parse(string(value))
	default:
		array := reflect.ValueOf(input)
		if array.Kind() == reflect.Slice || array.Kind() == reflect.Array {
			for index := 0; index < array.Len(); index++ {
				if text, ok := array.Index(index).Interface().(string); ok {
					values = append(values, text)
				}
			}
		}
	}
	return definition.normalize(values)
}

// decode reads one complete JSON document with numeric tokens available for string conversion.
func (definition *stringListDefinition) decode(text string) (any, error) {
	if !utf8.ValidString(text) || !json.Valid([]byte(text)) {
		return nil, &FieldError{Field: definition.name, Code: "json"}
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, &FieldError{Field: definition.name, Code: "json"}
	}
	return value, nil
}

// normalize retains the first spelling of each label and applies the configured cap.
func (definition *stringListDefinition) normalize(values []any) ([]string, error) {
	items := []string{}
	seen := make(map[string]struct{})
	lowercase := cases.Lower(language.Und)
	for _, value := range values {
		if !definition.rejectOverflow && definition.maxItems != nil && len(items) >= *definition.maxItems {
			break
		}
		text, valid := coerceFieldText(value)
		if !valid || !utf8.ValidString(text) {
			return nil, &FieldError{Field: definition.name, Code: "json"}
		}
		item := strings.Join(strings.FieldsFunc(text, ecmascript.IsSpace), " ")
		key := lowercase.String(item)
		if _, exists := seen[key]; item != "" && !exists {
			seen[key] = struct{}{}
			items = append(items, item)
		}
	}
	return items, nil
}

// encodeStringList serializes labels with the same escaping as the JSON field.
func encodeStringList(items []string) string {
	document := []byte{'['}
	for index, item := range items {
		if index != 0 {
			document = append(document, ',')
		}
		document = ecmascript.AppendJSONString(document, item)
	}
	return string(append(document, ']'))
}

type configuredStringList []string

type stringListValue struct {
	definition *stringListDefinition
	items      []string
}

// Set adopts normalized input only after the entire retained list has parsed.
func (value *stringListValue) Set(input any) error {
	if defaults, ok := input.(configuredStringList); ok {
		value.items = slices.Clone([]string(defaults))
		return nil
	}
	items, err := value.definition.parse(input)
	if err == nil {
		value.items = items
	}
	return err
}

// Scan treats SQL NULL as the application default and parses other stored JSON before normalization.
func (value *stringListValue) Scan(source any) error {
	if source == nil {
		return value.Set(configuredStringList(value.definition.defaultList()))
	}
	text, err := stringFromSQL(source)
	if err != nil {
		return err
	}
	if text == "" {
		return value.Set(nil)
	}
	decoded, err := value.definition.decode(text)
	if err != nil {
		return err
	}
	return value.Set(decoded)
}

// Prepare enforces model constraints before producing a compact JSON parameter.
func (value *stringListValue) Prepare(context.Context) (driver.Value, error) {
	if err := value.Validate(); err != nil {
		return nil, err
	}
	items, err := value.definition.parse(value.items)
	if err != nil {
		return nil, err
	}
	return encodeStringList(items), nil
}

// Validate checks list presence and bounds without encoding JSON.
func (value *stringListValue) Validate() error {
	if value.definition.required && value.items == nil {
		return &FieldError{Field: value.definition.name, Code: "required"}
	}
	if limit := value.definition.maxItems; limit != nil && len(value.items) > *limit {
		return &FieldError{Field: value.definition.name, Code: "maxItems"}
	}
	return nil
}

// Saved retains the current list for subsequent record operations.
func (*stringListValue) Saved() {}

// Display returns a detached label slice so public mutation cannot alter the bound field.
func (value *stringListValue) Display() (any, bool) { return slices.Clone(value.items), true }

// ApplicationValue returns the same detached label array independently of public serialization.
func (value *stringListValue) ApplicationValue() any { return slices.Clone(value.items) }
