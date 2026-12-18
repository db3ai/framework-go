package migrations

import (
	"slices"
	"strings"
)

// Inspection converts a native model snapshot into the shared catalog format.
// The native schema verifier separately checks engine and collation declarations.
func (snapshot Snapshot) Inspection() (InspectionSnapshot, error) {
	canonical, err := NewSnapshot(snapshot.Tables...)
	if err != nil {
		return InspectionSnapshot{}, err
	}
	report := InspectionSnapshot{FormatVersion: 1, Dialect: "mariadb", Tables: []InspectionTable{}}
	for _, table := range canonical.Tables {
		result := InspectionTable{Name: table.Name, Columns: []InspectionColumn{}, Indexes: []InspectionIndex{}, ForeignKeys: []InspectionForeignKey{}}
		for _, column := range table.Columns {
			unique := slices.ContainsFunc(table.Indexes, func(index SchemaIndex) bool {
				return index.Unique && len(index.Columns) == 1 && index.Columns[0] == column.Name
			})
			extra := ""
			if column.AutoIncrement {
				extra = "auto_increment"
			}
			result.Columns = append(result.Columns, InspectionColumn{
				Name: column.Name, Type: portableColumnType(column.SQLType, extra), Nullable: column.Nullable,
				Primary: slices.Contains(table.PrimaryKey, column.Name), Unique: unique, Default: column.Default,
			})
		}
		for _, index := range table.Indexes {
			kind := "normal"
			if index.Vector {
				kind = "vector"
			}
			value := InspectionIndex{Name: index.Name, Unique: index.Unique, Type: kind}
			for _, name := range index.Columns {
				value.Columns = append(value.Columns, InspectionIndexColumn{Name: name})
			}
			result.Indexes = append(result.Indexes, value)
		}
		for _, link := range table.ForeignKeys {
			name := link.Name
			if link.LegacyUnnamed {
				name = ""
			}
			result.ForeignKeys = append(result.ForeignKeys, InspectionForeignKey{
				Name: name, Column: link.Column, ReferencesTable: link.TargetTable, ReferencesColumn: link.TargetColumn,
				OnDelete: strings.ToUpper(link.OnDelete), OnUpdate: strings.ToUpper(link.OnUpdate),
			})
		}
		report.Tables = append(report.Tables, result)
	}
	return report, nil
}
