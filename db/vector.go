package db

import (
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"slices"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
)

// VectorOptions declares native vector storage and its ordinary projection policy.
type VectorOptions struct {
	Column     string
	Dimensions int
	// Dialect defaults to MariaDB for existing model declarations.
	Dialect           Dialect
	Required          bool
	Unindexed         bool
	IndexName         string
	Hidden            bool
	SelectedByDefault bool
}

// Vector creates a native float32 field. MariaDB adds a cosine index for required
// vectors unless explicitly unindexed. Selection and public visibility are independent.
func Vector(name string, options VectorOptions) (Field, error) {
	if options.Dialect == "" {
		options.Dialect = DialectMariaDB
	}
	if options.Dialect != DialectMariaDB && options.Dialect != DialectMySQL {
		return Field{}, fmt.Errorf("vector storage for field %q requires a MySQL or MariaDB connection", name)
	}
	columnType, err := options.Dialect.VectorColumnType(options.Dimensions)
	if err != nil {
		return Field{}, fmt.Errorf("invalid vector field %q: %w", name, err)
	}
	if options.IndexName != "" && !columnIdentifier.MatchString(options.IndexName) {
		return Field{}, fmt.Errorf("invalid index for vector field %q", name)
	}
	// Converts an assigned or hydrated value into independent validated field state.
	parse := func(input any) ([]float32, error) {
		vector, err := vectorComponents(input)
		if err != nil {
			return nil, &FieldError{Field: name, Code: "numberArray"}
		}
		if len(vector) == 0 && options.Required {
			return nil, &FieldError{Field: name, Code: "required"}
		}
		if len(vector) > options.Dialect.MaxVectorDimensions() ||
			(options.Dimensions != 0 && len(vector) != options.Dimensions) {
			return nil, &FieldError{Field: name, Code: "dimensions"}
		}
		return vector, nil
	}
	codec := scalarCodec[[]float32]{
		parse: parse,
		scan:  parse,
		// Encodes the already validated vector for the configured backend.
		encode: func(value []float32) driver.Value {
			wire, _ := options.Dialect.VectorValue(value)
			return wire
		},
		// Prevents callers from mutating a record's bound vector by retaining its slice.
		display: func(value []float32) any { return slices.Clone(value) },
	}
	return Field{
		Name: name, Column: options.Column, vector: &options, explicitSelection: !options.SelectedByDefault,
		omitProjection: options.Hidden,
		// Binds a new value for each record, keeping hidden vectors out of public JSON.
		Bind: func() BoundField {
			return &vectorValue{
				scalarValue: scalarValue[[]float32]{field: name, required: options.Required, codec: codec},
				hidden:      options.Hidden,
			}
		},
		Storage: migrations.SchemaColumn{SQLType: columnType, Nullable: !options.Required},
	}.WithValidation(presenceRule(options.Required), validation.Rule{Name: validation.Array}), nil
}

type vectorValue struct {
	scalarValue[[]float32]
	hidden bool
}

// Set accepts empty text and JSON null as clearing inputs for a nullable vector.
func (value *vectorValue) Set(input any) error {
	if text, ok := input.(string); ok {
		trimmed := ecmascript.TrimSpace(text)
		if trimmed == "" || trimmed == "null" {
			input = nil
		}
	}
	return value.scalarValue.Set(input)
}

// Display omits configured private vectors even when explicitly loaded as SQL NULL.
func (value *vectorValue) Display() (any, bool) {
	if value.hidden {
		return nil, false
	}
	return value.scalarValue.Display()
}

// Vector copies a selected vector for trusted application use, including a hidden field.
// A selected SQL NULL returns nil with loaded true.
func (record *Record) Vector(name string) (values []float32, loaded bool) {
	index, found := record.model.index[name]
	if !found {
		return nil, false
	}
	field := record.fields[index]
	vector, ok := field.bound.(*vectorValue)
	if !ok || !field.loaded {
		return nil, false
	}
	if vector.value == nil {
		return nil, true
	}
	return slices.Clone(*vector.value), true
}

// vectorComponents normalizes supported Go, JSON and MariaDB representations to finite float32 values.
func vectorComponents(input any) ([]float32, error) {
	var vector []float32
	switch value := input.(type) {
	case []float32:
		vector = slices.Clone(value)
	case []float64:
		vector = make([]float32, len(value))
		for index, component := range value {
			vector[index] = float32(component)
		}
	case []byte:
		if len(value)%4 != 0 {
			return nil, fmt.Errorf("invalid binary vector length")
		}
		vector = make([]float32, len(value)/4)
		for index := range vector {
			vector[index] = math.Float32frombits(binary.LittleEndian.Uint32(value[index*4:]))
		}
	case string:
		var decoded []any
		if err := json.Unmarshal([]byte(value), &decoded); err != nil {
			return nil, err
		}
		return vectorComponents(decoded)
	case []any:
		vector = make([]float32, len(value))
		for index, component := range value {
			switch number := component.(type) {
			case float64:
				vector[index] = float32(number)
			case json.Number:
				entry, err := number.Float64()
				if err != nil {
					return nil, fmt.Errorf("invalid vector component %d", index)
				}
				vector[index] = float32(entry)
			default:
				return nil, fmt.Errorf("invalid vector component %d", index)
			}
		}
	default:
		return nil, fmt.Errorf("invalid vector type")
	}
	for _, component := range vector {
		if !finiteVectorNumber(component) {
			return nil, fmt.Errorf("non-finite vector component")
		}
	}
	return vector, nil
}

// parameter shapes one value placeholder from the field's fixed storage codec.
func (field Field) parameter() string {
	if field.vector != nil && field.vector.Dialect == DialectMariaDB {
		return "VEC_FromText(?)"
	}
	return "?"
}
