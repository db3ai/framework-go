package db

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
)

// DecimalOptions describes a numeric model field backed by a MariaDB DECIMAL column.
type DecimalOptions struct {
	Column   string
	Required bool
	// Precision defaults to twelve total digits. A nil Scale defaults to four fractional digits.
	Precision int
	Scale     *int
	// Min and Max are inclusive assignment limits evaluated before storage rounding.
	Min *float64
	Max *float64
	// Default supplies the initial application value and a scale-aware SQL literal.
	Default *float64
}

// Decimal builds a numeric field with DECIMAL storage and numeric application and JSON values.
func Decimal(name string, options DecimalOptions) Field {
	precision := options.Precision
	if precision == 0 {
		precision = 12
	}
	scale := 4
	if options.Scale != nil {
		scale = *options.Scale
	}
	minimum, maximum := math.Inf(-1), math.Inf(1)
	if options.Min != nil {
		minimum = *options.Min
	}
	if options.Max != nil {
		maximum = *options.Max
	}
	var fallback *float64
	if options.Default != nil {
		fallback, _ = parseDecimalField(*options.Default)
	}
	// Apply the declared bounds independently from conversion and store rounding.
	checkBounds := func(value float64) error {
		if value < minimum {
			return &FieldError{Field: name, Code: "min"}
		}
		if value > maximum {
			return &FieldError{Field: name, Code: "max"}
		}
		return nil
	}
	// Bounds constrain writes. Hydration and predicates still accept older stored values.
	parse := func(input any) (*float64, error) {
		value, err := parseDecimalField(input)
		if value == nil {
			return nil, err
		}
		if failure := checkBounds(*value); failure != nil {
			return nil, failure
		}
		return value, nil
	}
	field := nullableScalarField(name, options.Column, options.Required, fallback, parse, parseDecimalField, decimalBinding, checkBounds)
	field.Filter = func(input any) (driver.Value, error) {
		value, err := parseDecimalField(input)
		if value == nil {
			return nil, err
		}
		return decimalBinding(*value), nil
	}
	field.Storage = migrations.SchemaColumn{SQLType: fmt.Sprintf("decimal(%d,%d)", precision, scale), Nullable: !options.Required}
	field.Settings.Type = FieldSettingNumber
	field.requestRules = append(field.requestRules, validation.Rule{Name: validation.Number})
	if options.Min != nil {
		field.requestRules = append(field.requestRules, validation.Min(minimum))
	}
	if options.Max != nil {
		field.requestRules = append(field.requestRules, validation.Max(maximum))
	}
	if options.Default != nil {
		initial := *options.Default
		field.Default = func() (any, error) {
			if fallback == nil {
				return nil, &FieldError{Field: name, Code: "default"}
			}
			return initial, nil
		}
		field.Storage.Default = decimalDefault(initial, scale)
	}
	return field
}

// decimalBinding keeps MariaDB comparisons and half-way rounding in decimal arithmetic.
func decimalBinding(value float64) driver.Value { return strconv.FormatFloat(value, 'f', -1, 64) }

// decimalDefault emits the stored value that MariaDB's column default would produce.
func decimalDefault(value float64, scale int) json.RawMessage {
	text := strconv.FormatFloat(value, 'f', -1, 64)
	if scale >= 0 && scale <= 38 {
		if exact, ok := new(big.Rat).SetString(text); ok {
			return json.RawMessage(exact.FloatString(scale))
		}
	}
	return json.RawMessage(text)
}

// parseDecimalField converts supported Go numbers and form or SQL text to a finite numeric value.
func parseDecimalField(input any) (*float64, error) {
	if text, err := stringFromSQL(input); err == nil {
		if text == "" {
			return nil, nil
		}
		text = ecmascript.TrimSpace(text)
		if text == "" {
			zero := float64(0)
			return &zero, nil
		}
		if value, ok := ecmascript.ParseNumber(text); ok {
			return &value, nil
		}
		return nil, nil
	}
	if value, ok := input.(json.Number); ok {
		return parseDecimalField(value.String())
	}
	var value float64
	native := reflect.ValueOf(input)
	switch native.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		value = float64(native.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		value = float64(native.Uint())
	case reflect.Float32, reflect.Float64:
		value = native.Float()
	default:
		return nil, nil
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil, nil
	}
	return &value, nil
}
