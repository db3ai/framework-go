package db

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"slices"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db/migrations"
)

// JSONStorage selects the physical column for a JSON model value.
type JSONStorage string

const (
	JSONNative   JSONStorage = "json"
	JSONText     JSONStorage = "text"
	JSONLongText JSONStorage = "longtext"
)

// JSONOptions configures JSON assignment, storage and application defaults.
type JSONOptions struct {
	Column   string
	Storage  JSONStorage
	Required bool
	// Default is a decoded value, including a plain Go string as a JSON string value.
	Default any
	// DefaultFactory supplies a decoded application default when Default is absent.
	DefaultFactory func() any
}

type jsonDefinition struct {
	name         string
	required     bool
	defaultValue func() (json.RawMessage, error)
}

// JSON accepts decoded JSON values or JSON documents and uses the selected SQL storage type.
func JSON(name string, options JSONOptions) Field {
	definition := jsonDefinition{name: name, required: options.Required}
	if options.Default != nil {
		literal, err := definition.encode(options.Default)
		definition.defaultValue = func() (json.RawMessage, error) { return literal, err }
	} else if options.DefaultFactory != nil {
		definition.defaultValue = func() (json.RawMessage, error) { return definition.encode(options.DefaultFactory()) }
	}
	field := Field{
		Name: name, Column: options.Column,
		Bind: func() BoundField { return &jsonValue{definition: &definition} },
		Filter: func(input any) (driver.Value, error) {
			document, err := definition.document(input, false)
			return jsonSQLValue(document), err
		},
		Storage:  migrations.SchemaColumn{SQLType: options.Storage.columnType(), Nullable: !options.Required},
		Settings: FieldSetting{Type: FieldSettingJSON},
	}.WithValidation(presenceRule(options.Required))
	if definition.defaultValue != nil {
		field.Default = func() (any, error) {
			value, err := definition.defaultValue()
			return configuredJSONDefault(value), err
		}
	}
	return field
}

// columnType restricts the schema to the supported JSON storage variants.
func (storage JSONStorage) columnType() string {
	switch storage {
	case "", JSONNative:
		return "json"
	case JSONText, JSONLongText:
		return string(storage)
	default:
		return ""
	}
}

// document converts application input or a stored document using the field's JSON representation.
func (definition *jsonDefinition) document(input any, keepNumbers bool) (json.RawMessage, error) {
	var raw []byte
	switch text := input.(type) {
	case string:
		raw = []byte(text)
	case []byte:
		raw = text
	case json.RawMessage:
		raw = text
		keepNumbers = true
	case configuredJSONDefault:
		return json.RawMessage(text), nil
	default:
		return definition.encode(input)
	}
	return definition.normalize(raw, keepNumbers)
}

// normalize validates one document, preserving property order and rejecting invalid UTF-8.
func (definition *jsonDefinition) normalize(raw []byte, keepNumbers bool) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, &FieldError{Field: definition.name, Code: "json"}
	}
	document, err := normalizeJSONDocument(raw, keepNumbers)
	if err != nil {
		return nil, &FieldError{Field: definition.name, Code: "json"}
	}
	return document, nil
}

// encode detaches a decoded application value and maps top-level null to SQL NULL.
func (definition *jsonDefinition) encode(input any) (json.RawMessage, error) {
	if input == nil {
		return nil, nil
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(input); err != nil {
		return nil, &FieldError{Field: definition.name, Code: "json"}
	}
	return definition.normalize(buffer.Bytes(), true)
}

// configuredJSONDefault carries an already encoded default owned by the model.
type configuredJSONDefault json.RawMessage

type jsonValue struct {
	definition *jsonDefinition
	document   json.RawMessage
}

// Set changes the field only after the candidate is valid for the model.
func (value *jsonValue) Set(input any) error {
	document, err := value.definition.document(input, false)
	if err != nil {
		return err
	}
	if err := value.validate(document); err != nil {
		return err
	}
	value.document = document
	return nil
}

// Scan loads an existing JSON document and supplies the application default for SQL NULL.
func (value *jsonValue) Scan(source any) error {
	if source == nil && value.definition.defaultValue != nil {
		document, err := value.definition.defaultValue()
		if err == nil {
			value.document = document
		}
		return err
	}
	document, err := value.definition.document(source, true)
	if err == nil {
		value.document = document
	}
	return err
}

// validate rejects empty values in required JSON fields while permitting empty arrays and objects.
func (value *jsonValue) validate(document json.RawMessage) error {
	if value.definition.required && emptyJSONValue(document) {
		return &FieldError{Field: value.definition.name, Code: "required"}
	}
	return nil
}

// emptyJSONValue distinguishes JSON null and an empty JSON string from structured values.
func emptyJSONValue(document json.RawMessage) bool {
	return len(document) == 0 || bytes.Equal(document, []byte(`""`))
}

// jsonSQLValue unwraps JSON without adding a surrounding layer of quotes.
func jsonSQLValue(document json.RawMessage) driver.Value {
	if len(document) == 0 {
		return nil
	}
	return string(document)
}

// Prepare returns the SQL parameter for a validated application write.
func (value *jsonValue) Prepare(context.Context) (driver.Value, error) {
	return jsonSQLValue(value.document), value.Validate()
}

// Validate checks the decoded document without serializing or detaching it.
func (value *jsonValue) Validate() error {
	return value.validate(value.document)
}

// Saved keeps the committed document on the current record.
func (*jsonValue) Saved() {}

// ApplicationValue returns an independent document for field-aware projections.
func (value *jsonValue) ApplicationValue() any { return copyJSONValue(value.document) }

// Display returns detached JSON and projects defaults for empty application values.
func (value *jsonValue) Display() (any, bool) {
	if emptyJSONValue(value.document) && value.definition.defaultValue != nil {
		defaultValue, err := value.definition.defaultValue()
		if err == nil {
			return copyJSONValue(defaultValue), true
		}
	}
	return value.ApplicationValue(), true
}

// copyJSONValue protects a bound field from changes to its caller-visible document bytes.
func copyJSONValue(document json.RawMessage) any {
	if len(document) == 0 {
		return nil
	}
	return slices.Clone(document)
}
