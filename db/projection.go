package db

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ProjectionField maps one field definition to a logical output and a SQL row key.
type ProjectionField struct {
	// Field supplies the storage conversion and visibility rules.
	Field Field
	// Name replaces the model's logical field name when the result needs a different key.
	Name string
	// Alias selects a named SQL result column, leaving the source model unchanged.
	Alias string
	// Default supplies a value for a missing or NULL column.
	Default func() (any, error)
}

// ModelProjectionOptions selects and renames groups of fields from one model.
type ModelProjectionOptions struct {
	// Fields selects logical names. Nil selects all model fields.
	Fields []string
	// Except removes logical names after selection.
	Except []string
	// Prefix prepends a name to every selected field.
	Prefix string
	// Aliases and Defaults are indexed by the original logical names.
	Aliases  map[string]string
	Defaults map[string]func() (any, error)
}

// ProjectionField reuses a model's conversion and visibility rules for one result column.
func (model *Model) ProjectionField(name string) (ProjectionField, error) {
	index, present := model.index[name]
	if !present {
		return ProjectionField{}, &FieldError{Field: name, Code: "unknown"}
	}
	return ProjectionField{Field: snapshotProjectionField(model.fields[index])}, nil
}

// ProjectionFields copies selected model fields in declaration order, with optional output prefixes.
func (model *Model) ProjectionFields(options ModelProjectionOptions) []ProjectionField {
	include := projectionNames(options.Fields)
	exclude := projectionNames(options.Except)
	fields := make([]ProjectionField, 0, len(model.fields))
	for _, field := range model.fields {
		if (options.Fields != nil && !include[field.Name]) || exclude[field.Name] {
			continue
		}
		name := field.Name
		if options.Prefix != "" {
			name = options.Prefix + strings.ToUpper(name[:1]) + name[1:]
		}
		fields = append(fields, ProjectionField{
			Field: snapshotProjectionField(field), Name: name, Alias: options.Aliases[field.Name], Default: options.Defaults[field.Name],
		})
	}
	return fields
}

// snapshotProjectionField prevents edits to projected metadata from reaching the source model.
func snapshotProjectionField(field Field) Field {
	field.Storage.Default = slices.Clone(field.Storage.Default)
	field.Settings = field.Settings.clone()
	return field
}

// projectionNames indexes the authored selection for a single model definition.
func projectionNames(names []string) map[string]bool {
	result := make(map[string]bool, len(names))
	for _, name := range names {
		result[name] = true
	}
	return result
}

// Projection is an immutable, read-only result definition for joins and computed SQL rows.
type Projection struct {
	fields []ProjectionField
}

// DefineProjection validates the output keys and binds each to its declared SQL column or alias.
func DefineProjection(fields ...ProjectionField) (*Projection, error) {
	names := make(map[string]bool, len(fields))
	projection := &Projection{fields: make([]ProjectionField, 0, len(fields))}
	for _, spec := range fields {
		if spec.Name == "" {
			spec.Name = spec.Field.Name
		}
		if spec.Alias == "" {
			spec.Alias = spec.Field.Column
			if spec.Alias == "" {
				spec.Alias = spec.Field.Name
			}
		}
		if !logicalIdentifier.MatchString(spec.Name) || !columnIdentifier.MatchString(spec.Alias) ||
			spec.Field.Bind == nil || names[spec.Name] {
			return nil, fmt.Errorf("invalid projection field %q", spec.Name)
		}
		names[spec.Name] = true
		if spec.Default == nil && len(spec.Field.Storage.Default) > 0 {
			spec.Default = spec.Field.Default
		}
		projection.fields = append(projection.fields, spec)
	}
	return projection, nil
}

// ProjectedRow holds the field-owned application and display values of one result.
type ProjectedRow struct {
	appData map[string]any
	display map[string]any
}

// Value returns one public application value, preserving native types such as time.Time.
func (row ProjectedRow) Value(name string) (any, bool) {
	value, present := row.appData[name]
	return value, present
}

// AppData returns a new map of the row's public application values.
func (row ProjectedRow) AppData() map[string]any { return maps.Clone(row.appData) }

// Display returns a new map of field-formatted values suitable for an API response.
func (row ProjectedRow) Display() map[string]any { return maps.Clone(row.display) }

// MarshalJSON exposes display values and leaves underlying SQL values private.
func (row ProjectedRow) MarshalJSON() ([]byte, error) { return json.Marshal(row.display) }

// FromRow converts one named SQL row through fresh field state.
func (projection *Projection) FromRow(row map[string]any) (ProjectedRow, error) {
	result := ProjectedRow{
		appData: make(map[string]any, len(projection.fields)),
		display: make(map[string]any, len(projection.fields)),
	}
	for _, spec := range projection.fields {
		bound := spec.Field.Bind()
		if err := hydrateProjectionField(bound, spec, row[spec.Alias]); err != nil {
			return ProjectedRow{}, namedFieldError(spec.Name, err)
		}
		display, visible := bound.Display()
		if !visible || spec.Field.omitProjection {
			continue
		}
		application := display
		if field, ok := bound.(interface{ ApplicationValue() any }); ok {
			application = field.ApplicationValue()
		}
		result.appData[spec.Name], result.display[spec.Name] = application, display
	}
	return result, nil
}

// FromRows converts result maps in order and never returns a partial batch on failure.
func (projection *Projection) FromRows(rows []map[string]any) ([]ProjectedRow, error) {
	results := make([]ProjectedRow, 0, len(rows))
	for _, row := range rows {
		result, err := projection.FromRow(row)
		if err != nil {
			return nil, err
		}
		results = append(results, result)
	}
	return results, nil
}

// Scan converts the current row of a caller-owned SQL cursor using its result column labels.
// The caller advances and closes rows and checks their terminal error.
func (projection *Projection) Scan(rows *sql.Rows) (ProjectedRow, error) {
	columns, err := rows.Columns()
	if err != nil {
		return ProjectedRow{}, err
	}
	seen := make(map[string]bool, len(columns))
	values := make([]any, len(columns))
	destinations := make([]any, len(columns))
	for index, name := range columns {
		if seen[name] {
			return ProjectedRow{}, fmt.Errorf("duplicate projection result column %q", name)
		}
		seen[name] = true
		destinations[index] = &values[index]
	}
	if err := rows.Scan(destinations...); err != nil {
		return ProjectedRow{}, err
	}
	row := make(map[string]any, len(columns))
	for index, name := range columns {
		row[name] = values[index]
	}
	return projection.FromRow(row)
}

// hydrateProjectionField treats an absent SQL value as null and never runs a create-only generator.
func hydrateProjectionField(bound BoundField, spec ProjectionField, source any) error {
	if source == nil && spec.Default != nil {
		value, err := spec.Default()
		if err != nil {
			return err
		}
		if value != nil {
			return bound.Set(value)
		}
	}
	return bound.Scan(source)
}
