package db

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"strconv"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/internal/uuid"
	"github.com/db3ai/framework-go/validation"
)

// CharUUIDOptions configures a UUID stored as text in an ordinary CHAR column.
type CharUUIDOptions struct {
	Column             string
	Required           bool
	PreserveWhitespace bool
	// Length sets the physical column width. MaxLength limits trusted assignments.
	Length    int
	MaxLength int
	// Default supplies a literal to both the model and the database schema.
	Default *string
	// DefaultFactory supplies an application default when Default is absent.
	DefaultFactory func() string
	// GenerateV4 supplies the default factory when neither other default is set.
	GenerateV4 bool
}

type charUUIDDefinition struct {
	name               string
	required           bool
	preserveWhitespace bool
	maximum            int
	defaultValue       func() string
}

// CharUUID keeps UUID casing in storage and separates write validation from legacy lookups.
func CharUUID(name string, options CharUUIDOptions) Field {
	length := options.Length
	if length == 0 {
		length = 36
	}
	maximum := options.MaxLength
	if maximum == 0 {
		maximum = 36
	}
	definition := charUUIDDefinition{
		name: name, required: options.Required, preserveWhitespace: options.PreserveWhitespace,
		maximum: maximum, defaultValue: options.DefaultFactory,
	}
	if definition.defaultValue == nil && options.GenerateV4 {
		definition.defaultValue = uuid.NewV4
	}
	field := Field{
		Name: name, Column: options.Column,
		Storage: migrations.SchemaColumn{
			SQLType: "char(" + strconv.Itoa(length) + ")", Charset: "utf8mb4", Nullable: !options.Required,
		},
	}.WithValidation(presenceRule(options.Required), validation.Rule{Name: validation.String},
		validation.MaxLength(maximum), validation.Rule{Name: validation.UUID})
	if options.Default != nil {
		literal := *options.Default
		definition.defaultValue = func() string { return literal }
		field.Storage.Default, _ = json.Marshal(literal)
	}
	if definition.defaultValue != nil {
		field.Default = func() (any, error) { return charUUIDDefault(definition.defaultValue()), nil }
	}
	field.Bind = func() BoundField { return &charUUIDValue{definition: &definition} }
	field.Filter = func(input any) (driver.Value, error) {
		return nullableTextValue(definition.input(input)), nil
	}
	return field
}

// input applies assignment trimming and empty-value handling while retaining letter case.
func (definition *charUUIDDefinition) input(input any) *string {
	if input == nil {
		return nil
	}
	if configured, ok := input.(charUUIDDefault); ok {
		text := string(configured)
		return &text
	}
	text := validation.ChoiceText(input)
	if !definition.preserveWhitespace {
		text = ecmascript.TrimSpace(text)
	}
	if text == "" {
		return nil
	}
	return &text
}

// charUUIDDefault distinguishes a model-owned literal or factory from an assignment.
type charUUIDDefault string

type charUUIDValue struct {
	definition *charUUIDDefinition
	text       *string
}

// Set validates an assignment before replacing the bound value.
func (value *charUUIDValue) Set(input any) error {
	text := value.definition.input(input)
	if err := value.validate(text); err != nil {
		return err
	}
	value.text = text
	return nil
}

// Scan preserves text already stored in the database and resolves explicitly stored SQL NULL.
func (value *charUUIDValue) Scan(source any) error {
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
	value.text = &text
	return nil
}

// validate checks the current model constraints before writing a stored UUID.
func (value *charUUIDValue) validate(text *string) error {
	if text == nil || *text == "" {
		if value.definition.required {
			return &FieldError{Field: value.definition.name, Code: "required"}
		}
		return nil
	}
	if tableTextLength(*text) > value.definition.maximum {
		return &FieldError{Field: value.definition.name, Code: "maxLength"}
	}
	if !uuid.ValidText(*text) {
		return &FieldError{Field: value.definition.name, Code: "uuid"}
	}
	return nil
}

// Prepare emits assigned UUIDs and hydrated legacy keys in their existing SQL representation.
func (value *charUUIDValue) Prepare(context.Context) (driver.Value, error) {
	if value.text == nil && value.definition.required {
		return nil, &FieldError{Field: value.definition.name, Code: "required"}
	}
	return nullableTextValue(value.text), nil
}

// Validate checks the field's bounds and UUID format independently from hydration.
func (value *charUUIDValue) Validate() error {
	return value.validate(value.text)
}

// Saved keeps the acknowledged UUID on the record.
func (*charUUIDValue) Saved() {}

// ApplicationValue returns the bound text before applying any display defaults.
func (value *charUUIDValue) ApplicationValue() any { return nullableTextValue(value.text) }

// Display exposes the UUID or the configured display default for an empty value.
func (value *charUUIDValue) Display() (any, bool) {
	if value.text == nil || *value.text == "" {
		if fallback := value.definition.defaultValue; fallback != nil {
			return fallback(), true
		}
	}
	return value.ApplicationValue(), true
}
