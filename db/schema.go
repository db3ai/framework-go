package db

import (
	"fmt"
	"slices"

	"github.com/db3ai/framework-go/db/migrations"
)

// ModelSnapshot collects each field's declared storage without creating records or reaching a database.
func ModelSnapshot(models ...*Model) (migrations.Snapshot, error) {
	tables := make([]migrations.SchemaTable, 0, len(models))
	for _, model := range models {
		if model == nil {
			return migrations.Snapshot{}, fmt.Errorf("cannot collect a nil model")
		}
		schema, err := model.Schema()
		if err != nil {
			return migrations.Snapshot{}, err
		}
		tables = append(tables, schema)
	}
	return migrations.NewSnapshot(tables...)
}

// Schema resolves logical declarations to physical columns and links without loading any records.
func (model *Model) Schema() (migrations.SchemaTable, error) {
	table := migrations.SchemaTable{Name: model.table, PrimaryKey: []string{model.fields[model.key].Column}}
	for _, field := range model.fields {
		column := field.Storage
		if field.link != nil {
			target, err := field.link.targetModel()
			if err != nil {
				return migrations.SchemaTable{}, err
			}
			targetField := target.fields[target.key]
			column = targetField.Storage
			column.Nullable = !field.link.required
			column.AutoIncrement = false
			column.Default = nil
			column.Comment = field.Storage.Comment
			table.ForeignKeys = append(table.ForeignKeys, migrations.ForeignKey{
				Name: field.link.options.Constraint, Column: field.Column, TargetTable: target.table, TargetColumn: targetField.Column,
				OnDelete: field.link.options.OnDelete, OnUpdate: field.link.options.OnUpdate,
				LegacyUnnamed: field.link.options.LegacyUnnamed,
			})
		}
		if column.SQLType == "" {
			return migrations.SchemaTable{}, fmt.Errorf("field %s.%s needs a storage declaration", model.table, field.Name)
		}
		column.Name = field.Column
		column.Default = slices.Clone(column.Default)
		table.Columns = append(table.Columns, column)
		if options := field.vector; options != nil && options.Dialect.SupportsVectorIndexes() && options.Required && !options.Unindexed {
			name := options.IndexName
			if name == "" {
				name = field.Column
			}
			table.Indexes = append(table.Indexes, migrations.SchemaIndex{Name: name, Columns: []string{field.Column}, Vector: true})
		}
	}
	for _, index := range model.indexes {
		index.Columns = slices.Clone(index.Columns)
		for slot, name := range index.Columns {
			column, err := model.schemaColumn(name)
			if err != nil {
				return migrations.SchemaTable{}, err
			}
			index.Columns[slot] = column
		}
		table.Indexes = append(table.Indexes, index)
	}
	for _, foreign := range model.foreign {
		column, err := model.schemaColumn(foreign.Column)
		if err != nil {
			return migrations.SchemaTable{}, err
		}
		foreign.Column = column
		table.ForeignKeys = append(table.ForeignKeys, foreign)
	}
	return table, nil
}

// schemaColumn resolves only declared local fields, keeping request input out of DDL identifiers.
func (model *Model) schemaColumn(name string) (string, error) {
	index, exists := model.index[name]
	if !exists {
		return "", fmt.Errorf("unknown constraint field %s.%s", model.table, name)
	}
	if model.fields[index].encryptedJSON != nil {
		return "", fmt.Errorf("encrypted JSON field %s.%s cannot be indexed or used in a foreign key", model.table, name)
	}
	return model.fields[index].Column, nil
}
