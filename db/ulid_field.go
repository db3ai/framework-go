package db

import (
	"encoding/json"

	"github.com/db3ai/framework-go/internal/ulid"
	"github.com/db3ai/framework-go/validation"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

// ULIDGeneration selects who supplies a model's initial identifier.
type ULIDGeneration uint8

const (
	// ApplicationULID has a key ready as soon as the application creates the record.
	ApplicationULID ULIDGeneration = iota
	// ManualULID takes an explicit assignment or a configured default.
	ManualULID
	// DatabaseULID returns a database-supplied key when the insert omits it.
	DatabaseULID
)

// ULIDOptions configures an application model's fixed-width identifier field.
type ULIDOptions struct {
	Column     string
	Generation ULIDGeneration
	// Required, Trim and Uppercase all default to true.
	Required  *bool
	Trim      *bool
	Uppercase *bool
	// MaxLength limits assigned text in UTF-16 code units. Nil uses 26.
	MaxLength *int
	// Default becomes a literal SQL default. DefaultFactory supplies only application values.
	Default        *string
	DefaultFactory func() *string
}

// ULIDWithOptions accepts field-aware assignments and predicates and preserves stored identifier bytes.
func ULIDWithOptions(name string, options ULIDOptions) Field {
	maximum := 26
	if options.MaxLength != nil {
		maximum = *options.MaxLength
	}
	definition := textFieldDefinition{
		name: name, required: options.Required == nil || *options.Required,
		trim: options.Trim == nil || *options.Trim, maxLength: &maximum,
		fallback: textFallback(options.Default, options.DefaultFactory),
		valid:    ulid.ValidText, formatRule: validation.ULID,
	}
	if options.Uppercase == nil || *options.Uppercase {
		definition.normalize = func(text string) (string, bool) {
			return cases.Upper(language.Und).String(text), true
		}
	}
	field := definition.field(options.Column, "char(26)", "")
	field.Storage = ulidStorage(!definition.required)
	if options.Default != nil {
		field.Storage.Default, _ = json.Marshal(*options.Default)
	}
	if options.Generation == DatabaseULID {
		field.databaseULID = true
		if definition.fallback == nil {
			field.Default = nil
		}
	}
	if options.Generation == ApplicationULID {
		field.Default = func() (any, error) {
			configured := definition.defaultValue()
			if configured != nil && *configured != "" {
				return configuredText{configured}, nil
			}
			id, err := NewID()
			return configuredText{&id}, err
		}
	}
	return field
}
