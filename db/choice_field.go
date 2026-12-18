package db

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"slices"
	"strconv"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

// ChoiceOptions declares a VARCHAR-backed list of permitted model values.
type ChoiceOptions struct {
	Column             string
	Choices            []string
	Required           bool
	CaseInsensitive    bool
	PreserveWhitespace bool
	// Length controls the SQL column. MaxLength can override the assignment limit.
	Length    int
	MaxLength int
	// Default is a literal value for new records and the generated SQL column.
	Default *string
	// DefaultFunc supplies a per-record default when Default is absent. It has no SQL default.
	DefaultFunc func() string
}

type choiceDefinition struct {
	name               string
	required           bool
	caseInsensitive    bool
	preserveWhitespace bool
	maxLength          int
	byKey              map[string]string
	fallback           *string
	defaultValue       func() string
}

// Choice normalizes assignments and lookups to declared strings and publishes their order to Cloud.
func Choice(name string, options ChoiceOptions) Field {
	length := options.Length
	if length == 0 {
		length = options.MaxLength
	}
	if length == 0 {
		length = 255
	}
	maximum := options.MaxLength
	if maximum == 0 {
		maximum = length
	}
	definition := &choiceDefinition{
		name: name, required: options.Required, caseInsensitive: options.CaseInsensitive,
		preserveWhitespace: options.PreserveWhitespace, maxLength: maximum,
		byKey: make(map[string]string, len(options.Choices)), defaultValue: options.DefaultFunc,
	}
	choices := make([]any, len(options.Choices))
	for i, choice := range options.Choices {
		key := definition.key(choice)
		if _, found := definition.byKey[key]; !found {
			definition.byKey[key] = choice
		}
		choices[i] = choice
	}
	field := Field{
		Name: name, Column: options.Column,
		Bind: func() BoundField { return &choiceValue{definition: definition} },
		Filter: func(input any) (driver.Value, error) {
			return nullableTextValue(definition.parse(input)), nil
		},
		Storage: migrations.SchemaColumn{
			SQLType: "varchar(" + strconv.Itoa(length) + ")", Charset: "utf8mb4", Nullable: !options.Required,
		},
		Settings: FieldSetting{Type: FieldSettingChoice, Choices: slices.Clone(options.Choices)},
	}.WithValidation(presenceRule(options.Required), validation.Rule{Name: validation.String},
		validation.MaxLength(maximum), validation.In(choices...))
	if options.Default != nil {
		literal := *options.Default
		definition.defaultValue = func() string { return literal }
		if canonical, found := definition.byKey[definition.key(literal)]; found {
			definition.fallback = &canonical
		}
		field.Storage.Default, _ = json.Marshal(literal)
	}
	if definition.defaultValue != nil {
		field.Default = func() (any, error) { return choiceDefault(definition.defaultValue()), nil }
	}
	return field
}

// key follows ECMAScript's non-locale lowercase matching, including multi-code-point casing.
func (definition *choiceDefinition) key(text string) string {
	if definition.caseInsensitive {
		return cases.Lower(language.Und).String(text)
	}
	return text
}

// parse converts form input and uses an allowed literal default for absent or unknown choices.
func (definition *choiceDefinition) parse(input any) *string {
	if input == nil {
		return definition.fallback
	}
	var text string
	switch input := input.(type) {
	case []byte:
		text = string(input)
	default:
		text = validation.ChoiceText(input)
	}
	if !definition.preserveWhitespace {
		text = ecmascript.TrimSpace(text)
	}
	if canonical, known := definition.byKey[definition.key(text)]; text != "" && known {
		return &canonical
	}
	return definition.fallback
}

// choiceDefault distinguishes model-owned defaults from normalized assignments on a new record.
type choiceDefault string

type choiceValue struct {
	definition *choiceDefinition
	text       *string
}

// Set validates a candidate before replacing the record's current choice.
func (value *choiceValue) Set(input any) error {
	text := value.definition.parse(input)
	if configured, ok := input.(choiceDefault); ok {
		literal := string(configured)
		text = &literal
	}
	if err := value.validate(text); err != nil {
		return err
	}
	value.text = text
	return nil
}

// validate checks canonical assignments and caller-owned defaults before a write.
func (value *choiceValue) validate(text *string) error {
	if text == nil || *text == "" {
		if value.definition.required {
			return &FieldError{Field: value.definition.name, Code: "required"}
		}
		return nil
	}
	if tableTextLength(*text) > value.definition.maxLength {
		return &FieldError{Field: value.definition.name, Code: "maxLength"}
	}
	if _, found := value.definition.byKey[value.definition.key(*text)]; !found {
		return &FieldError{Field: value.definition.name, Code: "choice"}
	}
	return nil
}

// Scan retains literal defaults for SQL NULL and normalizes legacy non-null tokens.
func (value *choiceValue) Scan(source any) error {
	if source == nil {
		value.text = nil
		if fallback := value.definition.defaultValue; fallback != nil {
			text := fallback()
			value.text = &text
		}
		return nil
	}
	text, err := stringFromSQL(source)
	if err != nil {
		return err
	}
	value.text = value.definition.parse(text)
	return nil
}

// Prepare enforces the field constraints before binding the stored value.
func (value *choiceValue) Prepare(context.Context) (driver.Value, error) {
	return nullableTextValue(value.text), value.Validate()
}

// Validate checks the currently bound choice against the declared choices.
func (value *choiceValue) Validate() error {
	return value.validate(value.text)
}

// Saved leaves the acknowledged scalar available on the existing record.
func (*choiceValue) Saved() {}

// ApplicationValue exposes the normalized value independently of a display fallback.
func (value *choiceValue) ApplicationValue() any { return nullableTextValue(value.text) }

// Display returns the projected choice and supplies a configured default for empty state.
func (value *choiceValue) Display() (any, bool) {
	if value.text == nil || *value.text == "" {
		if fallback := value.definition.defaultValue; fallback != nil {
			return fallback(), true
		}
	}
	return value.ApplicationValue(), true
}
