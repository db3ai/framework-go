package db

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
)

// TextOptions defines string assignment and column mapping.
type TextOptions struct {
	Column   string
	Required bool
	Trim     bool
	Max      int
	// Default uses the same literal for new records and the generated SQL column.
	Default *string
}

// TimestampGeneration sets when a record supplies its UTC timestamp.
type TimestampGeneration uint8

const (
	// ManualTime accepts explicit timestamp values.
	ManualTime TimestampGeneration = iota
	// CreationTime generates a timestamp on the first save.
	CreationTime
	// ModificationTime generates a timestamp on first and subsequent writes.
	ModificationTime
	// UpdateTime generates a timestamp only when an existing record is saved.
	UpdateTime
)

// suppliesTime reports whether this lifecycle event generates a timestamp.
func (generation TimestampGeneration) suppliesTime(insert bool) bool {
	if insert {
		return generation == CreationTime || generation == ModificationTime
	}
	return generation == UpdateTime || generation == ModificationTime
}

// acceptsTimestampInput reports whether a field permits trusted timestamp assignments.
func (field Field) acceptsTimestampInput() bool {
	return field.timestamp == ManualTime || field.allowTimestampInput
}

// scalarCodec handles per-type conversion while scalarValue owns each bound instance.
type scalarCodec[T any] struct {
	parse        func(any) (T, error)
	scan         func(any) (T, error)
	encode       func(T) driver.Value
	validate     func(T) error
	display      func(T) any
	application  func(T) any
	nullFallback *T
}

type scalarValue[T any] struct {
	field    string
	required bool
	codec    scalarCodec[T]
	value    *T
}

// Set validates assignment without altering an already bound value on failure.
func (value *scalarValue[T]) Set(input any) error {
	if input == nil {
		if value.required {
			return &FieldError{Field: value.field, Code: "required"}
		}
		value.value = nil
		return nil
	}
	canonical, err := value.codec.parse(input)
	if err == nil {
		value.value = &canonical
	}
	return err
}

// Scan hydrates an existing SQL value without running request normalization.
func (value *scalarValue[T]) Scan(source any) error {
	if source == nil {
		value.value = value.codec.nullFallback
		return nil
	}
	loaded, err := value.codec.scan(source)
	if err == nil {
		value.value = &loaded
	}
	return err
}

// Prepare shapes the database value and enforces required fields before writing.
func (value *scalarValue[T]) Prepare(context.Context) (driver.Value, error) {
	if value.value != nil {
		return value.codec.encode(*value.value), nil
	}
	if value.required {
		return nil, &FieldError{Field: value.field, Code: "required"}
	}
	return nil, nil
}

// Validate checks presence and the scalar's model rules without encoding it for storage.
func (value *scalarValue[T]) Validate() error {
	if value.value == nil {
		if value.required {
			return &FieldError{Field: value.field, Code: "required"}
		}
		return nil
	}
	if value.codec.validate != nil {
		return value.codec.validate(*value.value)
	}
	return nil
}

// Saved has no extra work for scalars. Their validated assignment is already canonical.
func (*scalarValue[T]) Saved() {}

// Display delegates serialization to this scalar type's codec.
func (value *scalarValue[T]) Display() (any, bool) {
	if value.value == nil {
		if value.codec.nullFallback != nil {
			return value.codec.display(*value.codec.nullFallback), true
		}
		return nil, true
	}
	return value.codec.display(*value.value), true
}

// ApplicationValue exposes the decoded scalar before display formatting.
func (value *scalarValue[T]) ApplicationValue() any {
	if value.value == nil {
		return nil
	}
	if value.codec.application != nil {
		return value.codec.application(*value.value)
	}
	return *value.value
}

// scalarField binds identical conversion rules to separate record instances and filters.
func scalarField[T any](name, column string, required bool, codec scalarCodec[T]) Field {
	bind := func() BoundField {
		return &scalarValue[T]{field: name, required: required, codec: codec}
	}
	return Field{
		Name: name, Column: column, Bind: bind, requestRules: []validation.Rule{presenceRule(required)},
		Filter: func(input any) (driver.Value, error) {
			if input == nil {
				return nil, nil
			}
			value := bind()
			if err := value.Set(input); err != nil {
				return nil, err
			}
			return value.Prepare(context.Background())
		},
	}
}

// nullableScalarField keeps null, conversion and public projection consistent for scalar codecs.
func nullableScalarField[T any](name, column string, required bool, fallback *T, parse, scan func(any) (*T, error), encode func(T) driver.Value, check func(T) error) Field {
	codec := scalarCodec[*T]{
		parse: func(input any) (*T, error) {
			value, err := parse(input)
			if err == nil && value == nil && required {
				return nil, &FieldError{Field: name, Code: "required"}
			}
			return value, err
		},
		scan: scan,
		validate: func(value *T) error {
			if value == nil {
				if required {
					return &FieldError{Field: name, Code: "required"}
				}
				return nil
			}
			if check != nil {
				return check(*value)
			}
			return nil
		},
		encode: func(value *T) driver.Value {
			if value == nil {
				return nil
			}
			return encode(*value)
		},
		application: func(value *T) any {
			if value == nil {
				return nil
			}
			return *value
		},
		display: func(value *T) any {
			if value != nil {
				return *value
			}
			if fallback != nil {
				return *fallback
			}
			return nil
		},
	}
	if fallback != nil {
		codec.nullFallback = &fallback
	}
	return scalarField(name, column, required, codec)
}

// Text preserves stored strings and gives new assignments an explicit normalization policy.
func Text(name string, options TextOptions) Field {
	// Check stored text without applying the assignment's optional trimming.
	check := func(value string) error {
		if options.Required && value == "" {
			return &FieldError{Field: name, Code: "required"}
		}
		if options.Max > 0 && ecmascript.UTF16Length(value) > options.Max {
			return &FieldError{Field: name, Code: "maxLength"}
		}
		return nil
	}
	field := stringField(name, options.Column, options.Required, func(input any) (string, error) {
		value, ok := input.(string)
		if !ok || !utf8.ValidString(value) {
			return "", &FieldError{Field: name, Code: "string"}
		}
		if options.Trim {
			value = strings.TrimSpace(value)
		}
		return value, check(value)
	}, check)
	kind := "longtext"
	if options.Max > 0 && options.Max <= 255 {
		kind = "varchar(" + strconv.Itoa(options.Max) + ")"
	} else if options.Max > 0 && options.Max <= 21_845 {
		kind = "text"
	}
	field.requestRules = append(field.requestRules, validation.Rule{Name: validation.String})
	if options.Max > 0 {
		field.requestRules = append(field.requestRules, validation.MaxLength(options.Max))
	}
	field.Storage = migrations.SchemaColumn{SQLType: kind, Charset: "utf8mb4", Nullable: !options.Required}
	if kind == "text" || kind == "longtext" {
		field.Settings.Type = FieldSettingLongText
	}
	if options.Default != nil {
		literal := *options.Default
		if options.Trim {
			literal = strings.TrimSpace(literal)
		}
		field.Default = func() (any, error) { return literal, nil }
		field.Storage.Default, _ = json.Marshal(literal)
	}
	return field
}

// ULID binds a canonical identifier, optionally generated on creation.
func ULID(name, column string, generate bool) Field {
	field := stringField(name, column, true, func(input any) (string, error) {
		value, ok := input.(string)
		if !ok || !ValidID(value) {
			return "", &FieldError{Field: name, Code: "ulid"}
		}
		return value, nil
	}, nil)
	if generate {
		field.Default = func() (any, error) { return NewID() }
	}
	field.Storage = ulidStorage(false)
	field.requestRules = append(field.requestRules, validation.Rule{Name: validation.ULID})
	return field
}

// ulidStorage keeps identifier comparison and foreign keys on the canonical ASCII byte order.
func ulidStorage(nullable bool) migrations.SchemaColumn {
	return migrations.SchemaColumn{SQLType: "char(26)", Charset: "ascii", Collation: "ascii_bin", Nullable: nullable}
}

// Email binds the canonical identity mailbox used by the authentication service.
// EmailAddress provides the configurable application model field.
func Email(name, column string) Field {
	field := stringField(name, column, true, func(input any) (string, error) {
		value, ok := input.(string)
		if !ok {
			return "", &FieldError{Field: name, Code: "email"}
		}
		var email EmailField
		if err := email.Set(value); err != nil {
			return "", &FieldError{Field: name, Code: "email"}
		}
		return email.Value(), nil
	}, nil)
	field.Storage = migrations.SchemaColumn{SQLType: "varchar(255)", Charset: "utf8mb4", Collation: "utf8mb4_bin"}
	field.Settings.Type = FieldSettingEmail
	field.requestRules = append(field.requestRules, validation.Rule{Name: validation.Email})
	return field
}

// Avatar stores a nullable media ID and projects it through the application's URL resolver.
func Avatar(name, column string, resolve func(string) string) Field {
	field := scalarField(name, column, false, scalarCodec[AvatarField]{
		parse: func(input any) (AvatarField, error) {
			var avatar AvatarField
			text, ok := input.(string)
			if !ok || avatar.Set(&text) != nil {
				return AvatarField{}, &FieldError{Field: name, Code: "ulid"}
			}
			return avatar, nil
		},
		scan: func(source any) (AvatarField, error) {
			text, err := stringFromSQL(source)
			if err != nil {
				return AvatarField{}, err
			}
			var avatar AvatarField
			if err := avatar.Set(&text); err != nil {
				return AvatarField{}, namedFieldError(name, err)
			}
			return avatar, nil
		},
		encode: func(value AvatarField) driver.Value {
			if id := value.StorageValue(); id != nil {
				return *id
			}
			return nil
		},
		display: func(value AvatarField) any {
			if url := value.URL(resolve); url != nil {
				return *url
			}
			return nil
		},
	})
	field.Storage = ulidStorage(true)
	field.requestRules = append(field.requestRules, validation.Rule{Name: validation.ULID})
	return field
}

// Timestamp normalizes UTC values and uses millisecond precision in SQL and JSON.
func Timestamp(name, column string, required bool, generation TimestampGeneration) Field {
	field := scalarField(name, column, required, scalarCodec[time.Time]{
		parse: func(input any) (time.Time, error) {
			value, err := timestampFromSQL(input)
			if err != nil {
				return time.Time{}, &FieldError{Field: name, Code: "timestamp"}
			}
			return value, nil
		},
		scan: readUTCDatetime,
		encode: func(value time.Time) driver.Value {
			return value.Format("2006-01-02 15:04:05.000")
		},
		display: func(value time.Time) any { return value.Format("2006-01-02T15:04:05.000Z") },
	})
	field.timestamp = generation
	field.nullableTimestamp = !required
	field.Storage = migrations.SchemaColumn{SQLType: "datetime(3)", Nullable: !required}
	field.Settings.Type = FieldSettingDatetime
	return field
}

// readUTCDatetime preserves UTC wall time from a DATETIME column even when the driver uses a local location.
func readUTCDatetime(source any) (time.Time, error) {
	if value, ok := source.(time.Time); ok {
		year, month, day := value.Date()
		hour, minute, second := value.Clock()
		return time.Date(year, month, day, hour, minute, second, value.Nanosecond(), time.UTC).Truncate(time.Millisecond), nil
	}
	return timestampFromSQL(source)
}

// stringField uses the same SQL hydration and display for each string-backed field.
func stringField(name, column string, required bool, parse func(any) (string, error), check func(string) error) Field {
	return scalarField(name, column, required, scalarCodec[string]{
		parse: parse, scan: stringFromSQL,
		validate: check,
		encode:   func(value string) driver.Value { return value },
		display:  func(value string) any { return value },
	})
}

// nullableTextValue unwraps nullable text for binding and public projection.
func nullableTextValue(value *string) driver.Value {
	if value == nil {
		return nil
	}
	return *value
}

// stringFromSQL handles both MariaDB driver string representations.
func stringFromSQL(source any) (string, error) {
	switch value := source.(type) {
	case string:
		return value, nil
	case []byte:
		return string(value), nil
	default:
		return "", errors.New("stored field is not text")
	}
}

// coerceFieldText applies JavaScript string conversion to supported decoded values.
// JSON objects with an own toString property cannot supply the inherited conversion.
func coerceFieldText(value any) (string, bool) {
	var number float64
	switch value := value.(type) {
	case json.Number:
		number, _ = value.Float64()
	case float64:
		number = value
	case float32:
		number = float64(value)
	case []any:
		parts := make([]string, len(value))
		for index, item := range value {
			if item != nil {
				part, valid := coerceFieldText(item)
				if !valid {
					return "", false
				}
				parts[index] = part
			}
		}
		return strings.Join(parts, ","), true
	case map[string]any:
		if _, shadowsConversion := value["toString"]; shadowsConversion {
			return "", false
		}
	}
	switch {
	case math.IsNaN(number):
		return "NaN", true
	case math.IsInf(number, 1):
		return "Infinity", true
	case math.IsInf(number, -1):
		return "-Infinity", true
	}
	return validation.ChoiceText(value), true
}

// timestampFromSQL interprets offset-free SQL datetimes as UTC.
func timestampFromSQL(source any) (time.Time, error) {
	if value, ok := source.(time.Time); ok {
		return value.UTC().Truncate(time.Millisecond), nil
	}
	text, err := stringFromSQL(source)
	if err != nil {
		return time.Time{}, err
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
		if value, err := time.Parse(layout, text); err == nil {
			return value.UTC().Truncate(time.Millisecond), nil
		}
	}
	return time.Time{}, errors.New("stored field is not a UTC timestamp")
}

// namedFieldError retains the validation code under the application's logical field name.
func namedFieldError(name string, err error) error {
	if group, ok := err.(interface{ Unwrap() []error }); ok {
		failures := group.Unwrap()
		named := make([]error, 0, len(failures))
		for _, failure := range failures {
			named = append(named, namedFieldError(name, failure))
		}
		return joinFieldErrors(named)
	}
	var field *FieldError
	if errors.As(err, &field) {
		return &FieldError{Field: name, Code: field.Code}
	}
	return err
}

// joinFieldErrors keeps the existing concrete error for a single failed rule.
func joinFieldErrors(failures []error) error {
	if len(failures) == 1 {
		return failures[0]
	}
	return errors.Join(failures...)
}
