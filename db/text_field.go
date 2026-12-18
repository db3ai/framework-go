package db

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"strconv"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
)

// StringOptions configures a VARCHAR field and its application text policy.
type StringOptions struct {
	Column   string
	Required bool
	// Length sets the VARCHAR width. Nil uses MaxLength or 255.
	Length *int
	// MaxLength sets the validation limit in UTF-16 code units. Nil uses Length or 255.
	MaxLength *int
	// Trim defaults to true and applies to assigned text and query operands.
	Trim *bool
	// Default is the literal application and SQL default. DefaultFactory supplies only application values.
	Default        *string
	DefaultFactory func() *string
}

// LongTextOptions configures optional limits and application defaults for a LONGTEXT field.
type LongTextOptions struct {
	Column   string
	Required bool
	// MaxLength sets the validation limit in UTF-16 code units. Nil leaves it unbounded.
	MaxLength *int
	// Trim defaults to true and applies to assigned text and query operands.
	Trim *bool
	// Default and DefaultFactory supply application defaults for fresh records and SQL NULL.
	Default        *string
	DefaultFactory func() *string
}

// String declares VARCHAR storage with independent storage and validation bounds.
func String(name string, options StringOptions) Field {
	return textFieldDefinition{name: name}.varchar(options, "")
}

// varchar applies the string column options and retains any field-specific format policy.
func (definition textFieldDefinition) varchar(options StringOptions, setting FieldSettingType) Field {
	width, maximum := 255, 255
	if options.Length != nil {
		width = *options.Length
		maximum = width
	}
	if options.MaxLength != nil {
		maximum = *options.MaxLength
		if options.Length == nil {
			width = maximum
		}
	}
	definition.required = options.Required
	definition.maxLength = &maximum
	definition.trim = options.Trim == nil || *options.Trim
	definition.fallback = textFallback(options.Default, options.DefaultFactory)
	field := definition.field(options.Column, "varchar("+strconv.Itoa(width)+")", setting)
	if options.Default != nil {
		field.Storage.Default, _ = json.Marshal(*options.Default)
	}
	return field
}

// LongText declares LONGTEXT storage with an optional application length bound.
func LongText(name string, options LongTextOptions) Field {
	definition := textFieldDefinition{
		name: name, required: options.Required, trim: options.Trim == nil || *options.Trim,
		fallback: textFallback(options.Default, options.DefaultFactory),
	}
	if options.MaxLength != nil {
		maximum := *options.MaxLength
		definition.maxLength = &maximum
	}
	return definition.field(options.Column, "longtext", FieldSettingLongText)
}

// textFallback captures a literal or retains the application's per-record factory.
func textFallback(literal *string, factory func() *string) func() *string {
	if literal == nil {
		return factory
	}
	text := *literal
	return func() *string { return &text }
}

type textFieldDefinition struct {
	name       string
	required   bool
	trim       bool
	maxLength  *int
	fallback   func() *string
	normalize  func(string) (string, bool)
	valid      func(string) bool
	formatRule validation.Name
}

// field binds independent text state and exposes raw request rules and physical column metadata.
func (definition *textFieldDefinition) field(column, storage string, setting FieldSettingType) Field {
	rules := []validation.Rule{presenceRule(definition.required), {Name: validation.String}}
	if definition.maxLength != nil {
		rules = append(rules, validation.MaxLength(*definition.maxLength))
	}
	if definition.formatRule != "" {
		rules = append(rules, validation.Rule{Name: definition.formatRule})
	}
	return Field{
		Name: definition.name, Column: column,
		Bind:    func() BoundField { return &boundText{definition: definition} },
		Default: func() (any, error) { return configuredText{definition.defaultValue()}, nil },
		Filter: func(input any) (driver.Value, error) {
			text, err := definition.parse(input)
			return nullableText(text), err
		},
		Storage:  migrations.SchemaColumn{SQLType: storage, Charset: "utf8mb4", Nullable: !definition.required},
		Settings: FieldSetting{Type: setting},
	}.WithValidation(rules...)
}

// parse converts assignments and predicates using the same coercion and optional normalization.
func (definition *textFieldDefinition) parse(input any) (*string, error) {
	if input == nil {
		return nil, nil
	}
	text, valid := coerceFieldText(input)
	if !valid || !utf8.ValidString(text) {
		return nil, &FieldError{Field: definition.name, Code: "string"}
	}
	if definition.trim {
		text = ecmascript.TrimSpace(text)
	}
	if text == "" {
		return nil, nil
	}
	if definition.normalize != nil {
		text, valid = definition.normalize(text)
		if !valid {
			return nil, nil
		}
	}
	return &text, nil
}

// defaultValue detaches the configured default for each bound record.
func (definition *textFieldDefinition) defaultValue() *string {
	if definition.fallback != nil {
		if text := definition.fallback(); text != nil {
			detached := *text
			return &detached
		}
	}
	return nil
}

type configuredText struct{ text *string }

type boundText struct {
	definition *textFieldDefinition
	text       *string
}

// Set normalizes caller input while retaining application defaults as configured.
func (value *boundText) Set(input any) error {
	if defaults, ok := input.(configuredText); ok {
		value.text = defaults.text
		return nil
	}
	text, err := value.definition.parse(input)
	if err == nil {
		value.text = text
	}
	return err
}

// Scan preserves stored text and uses an application default for SQL NULL.
func (value *boundText) Scan(source any) error {
	if source == nil {
		value.text = value.definition.defaultValue()
		return nil
	}
	text, err := stringFromSQL(source)
	if err == nil {
		value.text = &text
	}
	return err
}

// Prepare validates model writes before producing a nullable SQL parameter.
func (value *boundText) Prepare(context.Context) (driver.Value, error) {
	if err := value.Validate(); err != nil {
		return nil, err
	}
	return nullableText(value.text), nil
}

// Validate applies presence, length and format rules to the bound text.
func (value *boundText) Validate() error {
	definition := value.definition
	if value.text == nil || *value.text == "" {
		if definition.required {
			return &FieldError{Field: definition.name, Code: "required"}
		}
		return nil
	}
	text := *value.text
	var failures []error
	if definition.maxLength != nil && ecmascript.UTF16Length(text) > *definition.maxLength {
		failures = append(failures, &FieldError{Field: definition.name, Code: "maxLength"})
	}
	if definition.valid != nil && !definition.valid(text) {
		failures = append(failures, &FieldError{Field: definition.name, Code: string(definition.formatRule)})
	}
	return joinFieldErrors(failures)
}

// Saved retains the value included in the acknowledged SQL write.
func (*boundText) Saved() {}

// Display substitutes an application default when the bound text is empty.
func (value *boundText) Display() (any, bool) {
	if value.text == nil || *value.text == "" {
		if fallback := value.definition.defaultValue(); fallback != nil {
			return *fallback, true
		}
	}
	return value.ApplicationValue(), true
}

// ApplicationValue returns the stored or assigned value before display substitution.
func (value *boundText) ApplicationValue() any { return nullableText(value.text) }

// nullableText represents absent text as SQL and application null.
func nullableText(value *string) driver.Value {
	if value == nil {
		return nil
	}
	return *value
}
