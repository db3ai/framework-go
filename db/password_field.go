package db

import (
	"context"
	"database/sql/driver"
	"strconv"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/internal/passwordhash"
	"github.com/db3ai/framework-go/security"
	"github.com/db3ai/framework-go/validation"
)

// PasswordOptions configures private credentials with model-owned validation.
type PasswordOptions struct {
	Column   string
	Required bool
	// MinLength uses UTF-16 code units and defaults to twelve.
	MinLength *int
	// Length is the SQL hash column width and defaults to 255.
	Length int
	// Provider defaults to the application framework's scrypt implementation.
	Provider security.PasswordHash
}

// PasswordWithOptions binds a credential whose assignment and hash stay private.
func PasswordWithOptions(name string, options PasswordOptions) Field {
	minimum := 12
	if options.MinLength != nil {
		minimum = *options.MinLength
	}
	if options.Length == 0 {
		options.Length = 255
	}
	if options.Length < 1 || minimum < 0 {
		return Field{Name: name, Column: options.Column}
	}
	if options.Provider == nil {
		options.Provider = security.ScryptPasswordHash{}
	}
	return passwordModelField(name, options, minimum, false)
}

// Password binds the established required credential and its existing SQL column width.
func Password(name, column string, provider security.PasswordHash) Field {
	return passwordModelField(name, PasswordOptions{
		Column: column, Required: true, Length: 4096, Provider: provider,
	}, 12, true)
}

// passwordModelField declares private storage and independent state per record.
func passwordModelField(name string, options PasswordOptions, minimum int, validateOnAssignment bool) Field {
	return Field{
		Name: name, Column: options.Column, password: true,
		Storage: migrations.SchemaColumn{
			SQLType: "varchar(" + strconv.Itoa(options.Length) + ")",
			Charset: "ascii", Nullable: !options.Required,
		},
		Bind: func() BoundField {
			return &passwordValue{
				name: name, required: options.Required, minimum: minimum, validateOnAssignment: validateOnAssignment,
				field: NewPasswordField(options.Provider, ""),
			}
		},
	}.Hidden().WithoutSettings().WithValidation(
		presenceRule(options.Required), validation.Rule{Name: validation.String}, validation.MinLength(minimum),
	)
}

type passwordValue struct {
	name                 string
	required             bool
	minimum              int
	validateOnAssignment bool
	field                *PasswordField
}

// Set stages a new credential or cancels a pending change with an empty value.
func (value *passwordValue) Set(input any) error {
	if prepared, ok := input.(passwordhash.Prepared); ok {
		value.field.Discard()
		value.field.prepared = string(prepared)
		return nil
	}
	if value.validateOnAssignment {
		plaintext, ok := input.(string)
		if !ok {
			return &FieldError{Field: value.name, Code: "string"}
		}
		return namedFieldError(value.name, value.field.Set(plaintext))
	}
	if input == nil {
		value.field.Discard()
		return nil
	}
	plaintext, ok := coerceFieldText(input)
	if !ok {
		return &FieldError{Field: value.name, Code: "string"}
	}
	value.field.stage(plaintext)
	return nil
}

// Scan binds a stored credential independently from any pending plaintext.
func (value *passwordValue) Scan(source any) error {
	hash := ""
	if source != nil {
		var err error
		hash, err = stringFromSQL(source)
		if err != nil {
			return err
		}
	}
	value.field.Discard()
	value.field.committed = hash
	return nil
}

// Prepare returns SQL NULL for an absent optional credential.
func (value *passwordValue) Prepare(ctx context.Context) (driver.Value, error) {
	if err := value.Validate(); err != nil {
		return nil, err
	}
	if value.field.pending == nil && value.field.committed == "" && value.field.prepared == "" {
		return nil, nil
	}
	hash, err := value.field.Prepare(ctx)
	return hash, namedFieldError(value.name, err)
}

// Validate checks credential presence and length without deriving a hash.
func (value *passwordValue) Validate() error {
	if value.field.pending != nil {
		if ecmascript.UTF16Length(string(value.field.pending)) < value.minimum {
			return &FieldError{Field: value.name, Code: "minLength"}
		}
	} else if value.required && value.field.committed == "" && value.field.prepared == "" {
		return &FieldError{Field: value.name, Code: "required"}
	}
	return nil
}

// needsWrite keeps a committed credential out of an update after a change is cancelled.
func (value *passwordValue) needsWrite() bool {
	return value.field.pending != nil || value.field.prepared != "" || (value.required && value.field.committed == "")
}

// Saved commits the prepared hash after SQL acknowledges the write.
func (value *passwordValue) Saved() { value.field.Commit() }

// Display omits credentials from public projections.
func (*passwordValue) Display() (any, bool) { return nil, false }
