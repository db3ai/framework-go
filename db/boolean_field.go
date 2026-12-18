package db

import (
	"database/sql/driver"
	"encoding/json"
	"math"
	"reflect"
	"strings"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
)

// BooleanOptions defines column mapping, nullability and an optional literal default.
type BooleanOptions struct {
	Column   string
	Required bool
	Default  *bool
}

// Boolean owns nullable Boolean assignment and numeric MariaDB storage.
func Boolean(name string, options BooleanOptions) Field {
	var fallback *bool
	if options.Default != nil {
		literal := *options.Default
		fallback = &literal
	}
	field := nullableScalarField(name, options.Column, options.Required, fallback, parseBooleanField, parseBooleanField,
		func(value bool) driver.Value { return value }, nil)
	// Required constrains assignment. Query predicates can still select existing SQL NULL.
	field.Filter = func(input any) (driver.Value, error) {
		value, err := parseBooleanField(input)
		if value == nil {
			return nil, err
		}
		return *value, nil
	}
	field.Storage = migrations.SchemaColumn{SQLType: "tinyint", Nullable: !options.Required}
	field.Settings.Type = FieldSettingBoolean
	field.requestRules = append(field.requestRules, validation.Rule{Name: validation.Boolean})
	if fallback != nil {
		literal := *fallback
		field.Default = func() (any, error) { return literal, nil }
		field.Storage.Default = json.RawMessage("0")
		if literal {
			field.Storage.Default = json.RawMessage("1")
		}
	}
	return field
}

// parseBooleanField handles form spellings and Boolean or numeric SQL driver values.
func parseBooleanField(input any) (*bool, error) {
	if text, err := stringFromSQL(input); err == nil {
		switch strings.ToLower(ecmascript.TrimSpace(text)) {
		case "true", "1", "yes", "on":
			value := true
			return &value, nil
		case "false", "0", "no", "off":
			value := false
			return &value, nil
		default:
			return nil, nil
		}
	}
	if number, ok := input.(json.Number); ok {
		value, err := number.Float64()
		if err != nil {
			return nil, nil
		}
		input = value
	}
	var flag bool
	value := reflect.ValueOf(input)
	switch value.Kind() {
	case reflect.Bool:
		flag = value.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		flag = value.Int() != 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		flag = value.Uint() != 0
	case reflect.Float32, reflect.Float64:
		number := value.Float()
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return nil, nil
		}
		flag = number != 0
	default:
		return nil, nil
	}
	return &flag, nil
}
