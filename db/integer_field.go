package db

import (
	"database/sql/driver"
	"encoding/json"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
)

// IntegerOptions controls a model's SQL width, signedness and assignment bounds.
type IntegerOptions struct {
	Column   string
	Required bool
	Big      bool
	Unsigned bool
	// Min, Max and Default are optional signed literal configuration values.
	Min     *int64
	Max     *int64
	Default *int64
}

// Integer creates a nullable SQL integer field. It truncates fractions toward zero
// and preserves exact signed and unsigned storage values without rounding through float64.
func Integer(name string, options IntegerOptions) Field {
	var minimum, maximum *big.Int
	if options.Min != nil {
		minimum = big.NewInt(*options.Min)
	}
	if options.Max != nil {
		maximum = big.NewInt(*options.Max)
	}
	// Check the same model bounds on assigned and hydrated values.
	checkBounds := func(number *big.Int) error {
		if minimum != nil && number.Cmp(minimum) < 0 {
			return &FieldError{Field: name, Code: "min"}
		}
		if maximum != nil && number.Cmp(maximum) > 0 {
			return &FieldError{Field: name, Code: "max"}
		}
		return nil
	}
	// Enforce write bounds on assignment while retaining access to older rows.
	normalize := func(input any, assign bool) (*driver.Value, error) {
		number := integerInput(input)
		if number == nil {
			return nil, nil
		}
		if assign {
			if err := checkBounds(number); err != nil {
				return nil, err
			}
		}
		var result driver.Value
		if options.Unsigned && number.IsUint64() && (!assign || options.Big || number.BitLen() <= 32) {
			result = number.Uint64()
		} else if !options.Unsigned && number.IsInt64() && (!assign || options.Big || number.Int64() >= math.MinInt32 && number.Int64() <= math.MaxInt32) {
			result = number.Int64()
		} else {
			return nil, &FieldError{Field: name, Code: "integerRange"}
		}
		return &result, nil
	}
	var fallback *driver.Value
	if options.Default != nil {
		fallback, _ = normalize(*options.Default, false)
	}
	field := nullableScalarField(name, options.Column, options.Required, fallback,
		func(input any) (*driver.Value, error) { return normalize(input, true) },
		func(source any) (*driver.Value, error) { return normalize(source, false) },
		func(value driver.Value) driver.Value { return value },
		func(value driver.Value) error { return checkBounds(integerInput(value)) },
	)
	// Normalize predicates without applying the current write bounds to existing values.
	field.Filter = func(input any) (driver.Value, error) {
		value, err := normalize(input, false)
		if value == nil {
			return nil, err
		}
		return *value, nil
	}
	field.Settings.Type = FieldSettingNumber
	field.Storage = migrations.SchemaColumn{SQLType: "int", Nullable: !options.Required}
	if options.Big {
		field.Storage.SQLType = "bigint"
	}
	if options.Unsigned {
		field.Storage.SQLType += " unsigned"
	}
	field.requestRules = append(field.requestRules, validation.Rule{Name: validation.Integer})
	if options.Min != nil {
		field.requestRules = append(field.requestRules, validation.Min(float64(*options.Min)))
	}
	if options.Max != nil {
		field.requestRules = append(field.requestRules, validation.Max(float64(*options.Max)))
	}
	if options.Default != nil {
		literal := *options.Default
		field.Default = func() (any, error) { return literal, nil }
		field.Storage.Default = json.RawMessage(strconv.FormatInt(literal, 10))
	}
	return field
}

// integerInput accepts native scalars and database text without reducing stored integers to floats.
func integerInput(input any) *big.Int {
	switch value := input.(type) {
	case string:
		return integerText(value)
	case []byte:
		return integerText(string(value))
	case json.Number:
		return integerText(value.String())
	}
	value := reflect.ValueOf(input)
	switch value.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return big.NewInt(value.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return new(big.Int).SetUint64(value.Uint())
	case reflect.Float32, reflect.Float64:
		number := value.Float()
		if !math.IsNaN(number) && !math.IsInf(number, 0) {
			result, _ := new(big.Float).SetFloat64(number).Int(nil)
			return result
		}
	}
	return nil
}

// integerText parses form decimal and radix literals with exact truncation and bounded work.
func integerText(input string) *big.Int {
	if input == "" {
		return nil
	}
	text := ecmascript.TrimSpace(input)
	if text == "" {
		return big.NewInt(0)
	}
	if len(text) > 4096 || strings.Contains(text, "_") {
		return nil
	}
	if len(text) >= 2 && text[0] == '0' && strings.ContainsRune("xXoObB", rune(text[1])) {
		if value, ok := new(big.Int).SetString(text, 0); ok {
			return value
		}
		return nil
	}
	approximation, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(approximation) || math.IsInf(approximation, 0) || strings.ContainsAny(text, "pP") {
		return nil
	}
	if math.Abs(approximation) < 1 {
		return big.NewInt(0)
	}
	rational, ok := new(big.Rat).SetString(text)
	if !ok {
		return nil
	}
	return new(big.Int).Quo(rational.Num(), rational.Denom())
}
