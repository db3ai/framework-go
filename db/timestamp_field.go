package db

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"regexp"
	"strconv"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/ecmascript"
	"github.com/db3ai/framework-go/validation"
)

const timestampDisplay = "2006-01-02T15:04:05.000Z"
const timestampBinding = "2006-01-02 15:04:05.000"

var modelTimestampPattern = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2})(?:[T ]([0-9]{2}:[0-9]{2}:[0-5][0-9])(?:\.([0-9]{1,6}))?(Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9])?)?$`)

// TimestampOptions configures a time field with shared UTC conversion rules.
type TimestampOptions struct {
	Column     string
	Required   bool
	Generation TimestampGeneration
	// Precision is the column's fractional second precision between zero and six.
	Precision int
	// Datetime selects wall-clock storage for an existing DATETIME schema.
	Datetime bool
	// Default supplies a UTC instant to new records and the SQL column.
	Default *time.Time
	// DefaultFactory supplies an application default for each new record or SQL NULL.
	DefaultFactory func() *time.Time
}

// TimestampWithOptions declares timestamp storage while retaining milliseconds in the model.
func TimestampWithOptions(name string, options TimestampOptions) Field {
	field := Field{Name: name, Column: options.Column}
	if options.Precision < 0 || options.Precision > 6 {
		return field
	}
	sqlType := "timestamp"
	if options.Datetime {
		sqlType = "datetime"
	}
	if options.Precision > 0 {
		sqlType += "(" + strconv.Itoa(options.Precision) + ")"
	}
	field.Storage = migrations.SchemaColumn{SQLType: sqlType, Nullable: !options.Required}
	field.Settings.Type = FieldSettingDatetime
	field.timestamp = options.Generation
	field.allowTimestampInput = true
	field.nullableTimestamp = !options.Required
	field.requestRules = []validation.Rule{presenceRule(options.Required)}
	fallback := options.DefaultFactory
	if options.Default != nil {
		literal := options.Default.UTC().Truncate(time.Millisecond)
		field.Storage.Default, _ = json.Marshal(literal.Format(timestampBinding))
		fallback = func() *time.Time { return &literal }
	}
	if fallback != nil {
		field.Default = func() (any, error) {
			if value := fallback(); value != nil {
				return *value, nil
			}
			return nil, nil
		}
	}
	field.Bind = func() BoundField { return &boundTimestamp{name: name, required: options.Required, fallback: fallback} }
	field.Filter = func(input any) (driver.Value, error) {
		return bindTimestamp(parseModelTimestamp(input)), nil
	}
	return field
}

type boundTimestamp struct {
	name     string
	required bool
	fallback func() *time.Time
	value    *time.Time
}

// Set applies UTC conversion and leaves required validation to the write.
func (field *boundTimestamp) Set(input any) error {
	field.value = parseModelTimestamp(input)
	return nil
}

// Scan interprets SQL calendar components in UTC and applies a default to SQL NULL.
func (field *boundTimestamp) Scan(source any) error {
	if source == nil && field.fallback != nil {
		if value := field.fallback(); value != nil {
			return field.Set(*value)
		}
	}
	if value, ok := source.(time.Time); ok {
		year, month, day := value.Date()
		hour, minute, second := value.Clock()
		return field.Set(time.Date(year, month, day, hour, minute, second, value.Nanosecond(), time.UTC))
	}
	if source, ok := source.([]byte); ok {
		return field.Set(string(source))
	}
	return field.Set(source)
}

// Prepare validates presence and binds UTC calendar components to SQL.
func (field *boundTimestamp) Prepare(context.Context) (driver.Value, error) {
	return bindTimestamp(field.value), field.Validate()
}

// Validate checks the bound instant without applying SQL precision.
func (field *boundTimestamp) Validate() error {
	if field.required && field.value == nil {
		return &FieldError{Field: field.name, Code: "required"}
	}
	return nil
}

// Saved leaves the timestamp acknowledged by the record's write in place.
func (*boundTimestamp) Saved() {}

// Display projects an ISO UTC string with milliseconds or an explicit null.
func (field *boundTimestamp) Display() (any, bool) {
	if field.value == nil {
		return nil, true
	}
	return field.value.Format(timestampDisplay), true
}

// ApplicationValue returns the normalized instant for typed consumers.
func (field *boundTimestamp) ApplicationValue() any {
	if field.value == nil {
		return nil
	}
	return *field.value
}

// bindTimestamp sends one portable datetime value and leaves column precision to SQL.
func bindTimestamp(value *time.Time) driver.Value {
	if value == nil {
		return nil
	}
	return value.Format(timestampBinding)
}

// parseModelTimestamp accepts the shared ISO and SQL date forms without consulting the host zone.
func parseModelTimestamp(input any) *time.Time {
	if value, ok := input.(time.Time); ok {
		utc := value.UTC().Truncate(time.Millisecond)
		return &utc
	}
	text, ok := input.(string)
	if !ok {
		return nil
	}
	parts := modelTimestampPattern.FindStringSubmatch(ecmascript.TrimSpace(text))
	if parts == nil {
		return nil
	}
	clock, offset := parts[2], parts[4]
	if clock == "" {
		clock = "00:00:00"
	}
	switch len(offset) {
	case 0:
		offset = "Z"
	case 5:
		offset = offset[:3] + ":" + offset[3:]
	}
	fraction := (parts[3] + "000")[:3]
	date, err := time.Parse(time.RFC3339Nano, parts[1]+"T"+clock+"."+fraction+offset)
	if err != nil {
		return nil
	}
	utc := date.UTC()
	return &utc
}
