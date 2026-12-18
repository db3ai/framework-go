package db

import (
	"fmt"

	"github.com/db3ai/framework-go/db/migrations"
)

// CompileTableModels makes ordinary record models from a complete set of portable table designs.
func CompileTableModels(definitions []TableDefinition) ([]*Model, error) {
	tables, err := normalizeTableSet(definitions)
	if err != nil {
		return nil, err
	}
	return compileTableModels(tables)
}

// TableSchema combines the compiled storage with table and column comments from the design.
func TableSchema(definitions []TableDefinition) (migrations.Snapshot, error) {
	tables, err := normalizeTableSet(definitions)
	if err != nil {
		return migrations.Snapshot{}, err
	}
	models, err := compileTableModels(tables)
	if err != nil {
		return migrations.Snapshot{}, err
	}
	return designedTableSnapshot(tables, models)
}

// designedTableSnapshot adds table comments to a registry's field-owned schema.
func designedTableSnapshot(tables []TableDefinition, models []*Model) (migrations.Snapshot, error) {
	schemas := make([]migrations.SchemaTable, len(models))
	for i, model := range models {
		schema, err := model.Schema()
		if err != nil {
			return migrations.Snapshot{}, err
		}
		schema.Comment = tables[i].Help
		schemas[i] = schema
	}
	return migrations.NewSnapshot(schemas...)
}

// normalizeTableSet verifies names and all declared link targets before building any models.
func normalizeTableSet(definitions []TableDefinition) ([]TableDefinition, error) {
	tables := make([]TableDefinition, 0, len(definitions))
	names := make(map[string]bool, len(definitions))
	for _, definition := range definitions {
		table, err := normalizeTableDefinition(definition)
		if err != nil {
			return nil, err
		}
		if names[table.Name] {
			return nil, fmt.Errorf("two table files define %s", table.Name)
		}
		names[table.Name] = true
		tables = append(tables, table)
	}
	for _, table := range tables {
		for _, field := range table.Fields {
			if field.Link != nil && !names[field.Link.Table] {
				return nil, fmt.Errorf("%s.%s links to %s, which has no table file", table.Name, field.Name, field.Link.Table)
			}
		}
	}
	return tables, nil
}

// compileTableModels uses deferred links so even mutually linked designs compile without ordering constraints.
func compileTableModels(tables []TableDefinition) ([]*Model, error) {
	targets := make(map[string]*Model, len(tables))
	models := make([]*Model, 0, len(tables))
	for _, table := range tables {
		fields := []Field{ULID("id", "id", true)}
		fillable := make([]string, 0, len(table.Fields))
		for _, definition := range table.Fields {
			field := compileTableField(definition, targets).WithLabel(definition.Label)
			field.Storage.Comment = definition.Help
			fields = append(fields, field)
			fillable = append(fillable, field.Name)
		}
		model, err := DefineModel(ModelOptions{
			Table: table.Name, Primary: "id", Fields: fields, Fillable: fillable, LabelFields: table.Display,
		})
		if err != nil {
			return nil, err
		}
		targets[table.Name] = model
		models = append(models, model)
	}
	return models, nil
}

// compileTableField selects the record implementation used by a validated portable field type.
func compileTableField(definition TableFieldDefinition, targets map[string]*Model) Field {
	name := definition.Name
	switch definition.Type {
	case "text":
		return String(name, StringOptions{Required: definition.Required})
	case "longText":
		return LongText(name, LongTextOptions{Required: definition.Required})
	case "integer":
		return Integer(name, IntegerOptions{Required: definition.Required})
	case "number":
		scale := 6
		return Decimal(name, DecimalOptions{Required: definition.Required, Precision: 20, Scale: &scale})
	case "boolean":
		return Boolean(name, BooleanOptions{Required: definition.Required})
	case "datetime":
		field := Timestamp(name, name, definition.Required, ManualTime)
		field.Storage.SQLType = "timestamp"
		return field
	case "choice":
		return Choice(name, ChoiceOptions{Choices: definition.Choices, Required: definition.Required})
	case "email":
		return EmailAddress(name, EmailOptions{StringOptions: StringOptions{Required: definition.Required}})
	case "url":
		return URL(name, URLOptions{Required: definition.Required})
	case "json":
		return JSON(name, JSONOptions{Required: definition.Required})
	default:
		target := definition.Link.Table
		return Link(name, func() *Model { return targets[target] }, LinkOptions{
			Column: name, Required: definition.Required, OnDelete: "RESTRICT",
		})
	}
}
