package db

import (
	"bytes"
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/security"
)

// EncryptedJSONOptions controls physical storage and when records load the value.
type EncryptedJSONOptions struct {
	Column           string
	Required         bool
	SelectExplicitly bool
}

// EncryptedJSON defines a private, authenticated JSON field using the host's encryption service.
// Its model supplies the owning table and physical column when it binds record state.
func EncryptedJSON(name string, cipher *security.Encryption, options EncryptedJSONOptions) (Field, error) {
	if cipher == nil {
		return Field{}, errors.New("encrypted JSON requires an application encryption service")
	}
	return Field{
		Name: name, Column: options.Column,
		Storage:           migrations.SchemaColumn{SQLType: "longtext", Nullable: !options.Required},
		encryptedJSON:     &encryptedJSONDefinition{cipher: cipher, required: options.Required},
		explicitSelection: options.SelectExplicitly,
	}.Hidden().WithoutSettings().WithValidation(presenceRule(options.Required)), nil
}

type encryptedJSONDefinition struct {
	cipher   *security.Encryption
	required bool
}

// bind associates each ciphertext with the final physical table and column from the model.
func (definition *encryptedJSONDefinition) bind(table string, field Field) (func() BoundField, error) {
	if field.Default != nil || len(field.Storage.Default) != 0 || field.Filter != nil || field.Storage.AutoIncrement ||
		field.Storage.SQLType != "longtext" || field.Storage.Nullable == definition.required {
		return nil, fmt.Errorf("encrypted JSON field %q requires longtext storage without defaults, generated values or query conversion", field.Name)
	}
	context := []byte(table + ":" + field.Column)
	return func() BoundField {
		return &encryptedJSONValue{field: field.Name, definition: definition, context: context}
	}, nil
}

type encryptedJSONValue struct {
	field      string
	definition *encryptedJSONDefinition
	context    []byte
	document   json.RawMessage
}

// Set copies a JSON document or serializes an application value before adopting it.
func (value *encryptedJSONValue) Set(input any) error {
	var document []byte
	switch input := input.(type) {
	case string:
		document = []byte(input)
	case []byte:
		document = bytes.Clone(input)
	case json.RawMessage:
		document = bytes.Clone(input)
	default:
		var err error
		document, err = json.Marshal(input)
		if err != nil {
			return &FieldError{Field: value.field, Code: "json"}
		}
	}
	if !value.load(document) {
		return &FieldError{Field: value.field, Code: "json"}
	}
	return nil
}

// Scan authenticates a selected database value before exposing its decoded document to the record.
func (value *encryptedJSONValue) Scan(input any) error {
	if input == nil {
		value.load(nil)
		return nil
	}
	payload, err := stringFromSQL(input)
	if err != nil {
		return &FieldError{Field: value.field, Code: "decrypt"}
	}
	if payload == "" {
		value.load(nil)
		return nil
	}
	document, err := value.definition.cipher.Decrypt(payload, value.context)
	if err != nil || len(document) == 0 || !value.load(document) {
		return &FieldError{Field: value.field, Code: "decrypt"}
	}
	return nil
}

// load adopts an owned document and normalizes empty input and JSON null into SQL NULL.
func (value *encryptedJSONValue) load(document []byte) bool {
	if len(document) != 0 && !json.Valid(document) {
		clear(document)
		return false
	}
	clear(value.document)
	if len(document) == 0 || bytes.Equal(bytes.TrimSpace(document), []byte("null")) {
		clear(document)
		document = nil
	}
	value.document = document
	return true
}

// Prepare seals an assigned document for the normal record write path.
func (value *encryptedJSONValue) Prepare(ctx context.Context) (driver.Value, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := value.Validate(); err != nil {
		return nil, err
	}
	if len(value.document) == 0 {
		return nil, nil
	}
	sealed, err := value.definition.cipher.Encrypt(value.document, value.context)
	if err != nil {
		return nil, &FieldError{Field: value.field, Code: "encrypt"}
	}
	return sealed, nil
}

// Validate checks decoded secret data without encrypting it again.
func (value *encryptedJSONValue) Validate() error {
	if value.definition.required && (len(value.document) == 0 || bytes.Equal(bytes.TrimSpace(value.document), []byte(`""`))) {
		return &FieldError{Field: value.field, Code: "required"}
	}
	return nil
}

// Saved leaves the decoded document available to the record after successful persistence.
func (*encryptedJSONValue) Saved() {}

// Display omits the field from public record reads and projections.
func (*encryptedJSONValue) Display() (any, bool) { return nil, false }

// String keeps private values out of ordinary diagnostic formatting.
func (*encryptedJSONValue) String() string { return "encrypted JSON field" }

// GoString keeps private values out of Go-syntax diagnostic formatting.
func (*encryptedJSONValue) GoString() string { return "encrypted JSON field" }

// EncryptedJSON copies loaded plaintext for authorized server-side use.
// The boolean reports selection or assignment, including a loaded SQL NULL with no document.
func (record *Record) EncryptedJSON(name string) (json.RawMessage, bool, error) {
	index, found := record.model.index[name]
	if !found {
		return nil, false, &FieldError{Field: name, Code: "unknown"}
	}
	if record.model.fields[index].encryptedJSON == nil {
		return nil, false, &FieldError{Field: name, Code: "encryptedJSON"}
	}
	field := record.fields[index]
	if !field.loaded {
		return nil, false, nil
	}
	return bytes.Clone(field.bound.(*encryptedJSONValue).document), true, nil
}
