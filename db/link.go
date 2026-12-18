package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
)

// LinkOptions configures the local foreign-key column and whether it can be null.
type LinkOptions struct {
	Column   string
	Required bool
	// Constraint supplies the existing name when adopting a relationship in a stored schema.
	Constraint string
	OnDelete   string
	OnUpdate   string
	// LegacyUnnamed allows existing engine-assigned constraint names when adopting a table.
	LegacyUnnamed bool
}

type linkDefinition struct {
	name     string
	target   func() *Model
	required bool
	options  LinkOptions
}

// Link stores a target's primary value and expands it through explicit relation loads.
// Assign a scalar key, a JSON object with the logical key, a target record or a reference.
// The resolver must return the canonical target model and runs after declaration.
func Link(name string, target func() *Model, options LinkOptions) Field {
	column := options.Column
	if column == "" {
		column = name + "_id"
	}
	definition := &linkDefinition{name: name, target: target, required: options.Required, options: options}
	return Field{
		Name: name, Column: column, link: definition,
		Bind:   func() BoundField { return &linkValue{definition: definition} },
		Filter: definition.filter,
	}.WithValidation(presenceRule(options.Required))
}

// targetModel resolves the target lazily so models can refer to one another.
func (definition *linkDefinition) targetModel() (*Model, error) {
	if definition.target != nil {
		if model := definition.target(); model != nil {
			return model, nil
		}
	}
	return nil, fmt.Errorf("link field %q has no resolved target", definition.name)
}

// filter converts assignment and filter input to the target's SQL primary value.
func (definition *linkDefinition) filter(input any) (driver.Value, error) {
	if input == nil || input == "" {
		return nil, nil
	}
	target, err := definition.targetModel()
	if err != nil {
		return nil, err
	}
	primary := target.fields[target.key]
	switch value := input.(type) {
	case *Record:
		if value != nil && value.model == target && value.Persisted() {
			return value.key, nil
		}
	case *EntityRef:
		if value != nil && value.model == target {
			return value.id, nil
		}
	case map[string]any:
		if key, found := value[primary.Name]; found {
			switch key.(type) {
			case map[string]any, []any:
				return nil, &FieldError{Field: definition.name, Code: "linkTarget"}
			}
			if key == nil || key == "" {
				return nil, nil
			}
			return primary.Filter(key)
		}
	default:
		return primary.Filter(input)
	}
	return nil, &FieldError{Field: definition.name, Code: "linkTarget"}
}

type linkValue struct {
	definition *linkDefinition
	ref        *EntityRef
	expanded   bool
}

// Set assigns a target identity and discards the previous relation's read cache.
func (value *linkValue) Set(input any) error {
	id, err := value.definition.filter(input)
	if err != nil {
		return err
	}
	if id == nil && value.definition.required {
		return &FieldError{Field: value.definition.name, Code: "required"}
	}
	return value.bind(id)
}

// Scan hydrates the FK through the target's primary field while preserving its stored representation.
func (value *linkValue) Scan(source any) error {
	if source == nil {
		return value.bind(nil)
	}
	target, err := value.definition.targetModel()
	if err != nil {
		return err
	}
	primary := target.fields[target.key].Bind()
	if err := primary.Scan(source); err != nil {
		return err
	}
	id, err := primary.Prepare(context.Background())
	if err != nil {
		return err
	}
	return value.bind(id)
}

// bind keeps the canonical SQL identity separate from an optionally expanded projection.
func (value *linkValue) bind(id driver.Value) error {
	var ref *EntityRef
	if id != nil {
		target, err := value.definition.targetModel()
		if err != nil {
			return err
		}
		key, err := linkKey(id)
		if err != nil {
			return err
		}
		ref = &EntityRef{model: target, id: copyKey(id), key: key}
	}
	value.ref, value.expanded = ref, false
	return nil
}

// Prepare writes only the stored foreign key, regardless of relation loading.
func (value *linkValue) Prepare(context.Context) (driver.Value, error) {
	if value.ref != nil {
		return value.ref.id, nil
	}
	return nil, value.Validate()
}

// Validate enforces relation presence without fetching the target row.
func (value *linkValue) Validate() error {
	if value.definition.required && value.ref == nil {
		return &FieldError{Field: value.definition.name, Code: "required"}
	}
	return nil
}

// Saved preserves the current value and any explicitly loaded relation.
func (*linkValue) Saved() {}

// Display returns the FK or the included record's own public projection.
func (value *linkValue) Display() (any, bool) {
	if value.ref == nil {
		return nil, true
	}
	if !value.expanded {
		return value.ref.ID(), true
	}
	if value.ref.record == nil {
		return nil, true
	}
	return value.ref.record.Project(), true
}

// EntityRef holds one foreign key and its optional explicitly loaded record.
// A reference belongs to its record's caller and keeps that record's connection.
type EntityRef struct {
	model  *Model
	conn   Connection
	id     driver.Value
	key    any
	record *Record
	loaded bool
}

// ID returns the underlying foreign key, independent of its display representation.
func (ref *EntityRef) ID() driver.Value { return copyKey(ref.id) }

// Loaded returns the cached record and distinguishes a missing target from an unloaded link.
func (ref *EntityRef) Loaded() (*Record, bool) { return ref.record, ref.loaded }

// Query starts an identity-bound target query on the same connection.
// It lets the caller add application-specific target predicates.
func (ref *EntityRef) Query() Query {
	primary := ref.model.fields[ref.model.key]
	return ref.model.Query(ref.conn).where(equalCondition(primary.Column, ref.id))
}

// Load resolves the live target, returning nil for a missing row and caching that result.
// It leaves the owning record's projection as a foreign key.
func (ref *EntityRef) Load(ctx context.Context) (*Record, error) {
	if !ref.loaded {
		record, err := ref.Query().First(ctx)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		ref.record, ref.loaded = record, true
	}
	return ref.record, nil
}

// Reference exposes the selected link and returns a nil reference for an explicit null.
func (record *Record) Reference(name string) (*EntityRef, error) {
	index, ok := record.model.index[name]
	if !ok {
		return nil, &FieldError{Field: name, Code: "unknown"}
	}
	value, err := record.selectedLink(index)
	if err != nil {
		return nil, err
	}
	return value.ref, nil
}

// Include resolves one link and opts into nested output without making the FK dirty.
func (record *Record) Include(ctx context.Context, name string) error {
	index, ok := record.model.index[name]
	if !ok {
		return &FieldError{Field: name, Code: "unknown"}
	}
	value, err := record.selectedLink(index)
	if err != nil {
		return err
	}
	if value.ref != nil {
		if _, err := value.ref.Load(ctx); err != nil {
			return err
		}
	}
	value.expanded = true
	return nil
}

// selectedLink returns the bound field and pins references to the source SQL connection.
func (record *Record) selectedLink(index int) (*linkValue, error) {
	current := record.fields[index]
	value, ok := current.bound.(*linkValue)
	if !ok || !current.loaded {
		return nil, &FieldError{Field: record.model.fields[index].Name, Code: "unselectedLink"}
	}
	if value.ref != nil {
		value.ref.conn = record.conn
	}
	return value, nil
}

// WithRelation selects one link and opts into batched resolution and nested public output.
func (query Query) WithRelation(name string) Query {
	if query.err != nil {
		return query
	}
	index, ok := query.model.index[name]
	if !ok || query.model.fields[index].link == nil {
		query.err = &FieldError{Field: name, Code: "link"}
		return query
	}
	if !slices.Contains(query.relations, index) {
		query.relations = append(slices.Clone(query.relations), index)
	}
	return query
}

// loadRelation deduplicates foreign keys and shares each loaded target within this result.
func (query Query) loadRelation(ctx context.Context, index int, records []*Record) error {
	bindings := make([]any, 0, len(records))
	fields := make([]*linkValue, 0, len(records))
	byID := make(map[any]*Record)
	for _, record := range records {
		field, err := record.selectedLink(index)
		if err != nil {
			return err
		}
		if field.ref == nil {
			continue
		}
		fields = append(fields, field)
		if _, seen := byID[field.ref.key]; !seen {
			bindings = append(bindings, field.ref.id)
			byID[field.ref.key] = nil
		}
	}
	if len(bindings) == 0 {
		return nil
	}
	target := fields[0].ref.model
	primary := target.fields[target.key]
	// Keep each SQL statement comfortably below MariaDB's placeholder limit.
	for group := range slices.Chunk(bindings, 512) {
		result, err := target.Query(query.conn).where(inCondition(primary.Column, group)).read(ctx)
		if err != nil {
			return err
		}
		for _, record := range result {
			key, err := linkKey(record.key)
			if err != nil {
				return err
			}
			byID[key] = record
		}
	}
	for _, field := range fields {
		field.ref.record, field.ref.loaded = byID[field.ref.key], true
		field.expanded = true
	}
	return nil
}

type binaryKey string

// linkKey makes supported SQL scalars comparable without conflating text and binary values.
func linkKey(id driver.Value) (any, error) {
	switch value := id.(type) {
	case string, int64, uint64, bool:
		return value, nil
	case []byte:
		return binaryKey(value), nil
	case time.Time:
		return value.Round(0).UTC(), nil
	case float64:
		if !math.IsNaN(value) && !math.IsInf(value, 0) {
			return value, nil
		}
	}
	return nil, errors.New("link requires a scalar SQL primary value")
}

// copyKey keeps caller-visible binary keys from modifying field state.
func copyKey(id driver.Value) driver.Value {
	if bytes, ok := id.([]byte); ok {
		return slices.Clone(bytes)
	}
	return id
}
