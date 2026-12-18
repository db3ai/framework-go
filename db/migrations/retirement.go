package migrations

import (
	"fmt"
	"slices"
	"strings"
)

// PlanDropRetired renders outstanding removals from a prior retirement release.
// The supplied snapshot represents the currently released models after retirement.
func PlanDropRetired(snapshot Snapshot, set Set) (SchemaPlan, error) {
	current, err := checkedSnapshot(snapshot)
	if err != nil {
		return SchemaPlan{}, err
	}
	hash, err := current.Hash()
	if err != nil {
		return SchemaPlan{}, err
	}
	consumed := make(map[string]bool)
	for _, step := range set.migrations {
		for _, id := range step.dropsRetired {
			consumed[id] = true
		}
	}
	builder := schemaBuilder{options: SchemaOptions{AllowDestructive: true}, SchemaPlan: SchemaPlan{
		report: SchemaReport{From: hash, To: hash, Phase: Expand, Changes: []SchemaChange{}, Blocked: []SchemaChange{}},
	}}
	tables := make(map[string]SchemaTable, len(current.Tables))
	for _, table := range current.Tables {
		tables[strings.ToLower(table.Name)] = table
	}
	for _, step := range set.migrations {
		if len(step.retired) == 0 || consumed[step.ID] {
			continue
		}
		builder.report.DropsRetired = append(builder.report.DropsRetired, step.ID)
		for _, change := range step.retired {
			if stillRequired(change, tables, current) {
				builder.block(change.Operation, change.Table, change.Object, "the current models still require this storage")
				continue
			}
			builder.dropRetired(change)
		}
	}
	builder.statements = slices.Concat(builder.dropForeign, builder.dropIndex, builder.alter, builder.drops)
	return builder.SchemaPlan, nil
}

// dropRetired orders foreign keys and indexes before their columns or tables.
func (builder *schemaBuilder) dropRetired(change SchemaChange) {
	prefix := tableAlter(change.Table)
	switch change.Operation {
	case "drop_foreign_key":
		builder.enqueue(&builder.dropForeign, change.Operation, change.Table, change.Object, prefix+"DROP FOREIGN KEY "+quote(change.Object))
	case "drop_index":
		builder.enqueue(&builder.dropIndex, change.Operation, change.Table, change.Object, prefix+"DROP INDEX "+quote(change.Object))
	case "drop_column":
		builder.enqueue(&builder.alter, change.Operation, change.Table, change.Object, prefix+"DROP COLUMN "+quote(change.Object))
	case "drop_table":
		builder.enqueue(&builder.drops, change.Operation, change.Table, "", "DROP TABLE "+quote(change.Table))
	}
}

// stillRequired prevents a later model from reintroducing a staged object before cleanup.
func stillRequired(change SchemaChange, tables map[string]SchemaTable, current Snapshot) bool {
	table, present := tables[strings.ToLower(change.Table)]
	switch change.Operation {
	case "drop_table":
		return present || retirementReferenced(current, change.Table, "")
	case "drop_column":
		exists := slices.ContainsFunc(table.Columns, func(column SchemaColumn) bool { return strings.EqualFold(column.Name, change.Object) })
		return exists || retirementReferenced(current, change.Table, change.Object)
	case "drop_index":
		return slices.ContainsFunc(table.Indexes, func(index SchemaIndex) bool { return strings.EqualFold(index.Name, change.Object) })
	case "drop_foreign_key":
		return slices.ContainsFunc(table.ForeignKeys, func(link ForeignKey) bool { return strings.EqualFold(link.Name, change.Object) })
	default:
		return true
	}
}

// retirementReferenced checks aliases that MariaDB can resolve to the same physical target.
func retirementReferenced(current Snapshot, table, column string) bool {
	for _, definition := range current.Tables {
		for _, link := range definition.ForeignKeys {
			if strings.EqualFold(link.TargetTable, table) && (column == "" || strings.EqualFold(link.TargetColumn, column)) {
				return true
			}
		}
	}
	return false
}

// validateRetirements keeps each removal tied to one earlier step in the same owner's history.
func validateRetirements(steps []Migration) error {
	waiting := make(map[string][]SchemaChange)
	objects := make(map[SchemaChange]bool)
	for _, step := range steps {
		if len(step.Retired) == 0 && len(step.DropsRetired) == 0 {
			continue
		}
		if step.Phase != Expand || (len(step.Retired) > 0 && len(step.DropsRetired) > 0) {
			return fmt.Errorf("migration %s must separate retirement and cleanup into expansions", step.ID)
		}
		for _, change := range step.Retired {
			if !validRetirement(change) || objects[change] {
				return fmt.Errorf("migration %s has invalid or duplicate retired storage", step.ID)
			}
			objects[change] = true
		}
		if len(step.Retired) > 0 {
			waiting[step.ID] = step.Retired
		}
		for _, id := range step.DropsRetired {
			changes, found := waiting[id]
			if !found {
				return fmt.Errorf("migration %s needs an earlier outstanding retirement %s", step.ID, id)
			}
			for _, change := range changes {
				delete(objects, change)
			}
			delete(waiting, id)
		}
	}
	return nil
}

// validRetirement accepts only planner-owned object identities that safely render into SQL.
func validRetirement(change SchemaChange) bool {
	if !sqlName.MatchString(change.Table) || change.Reason != "" {
		return false
	}
	switch change.Operation {
	case "drop_table":
		return change.Object == ""
	case "drop_column", "drop_index", "drop_foreign_key":
		return sqlName.MatchString(change.Object)
	default:
		return false
	}
}

// checkRetirementOrder checks the locked pre-migration state, allowing complete fresh installs.
func checkRetirementOrder(history []historyEntry, pending []forwardStep) error {
	completed := make(map[string]bool)
	for _, entry := range history {
		if entry.state == applied {
			completed[entry.ID] = true
		}
	}
	if len(completed) == 0 {
		return nil
	}
	for _, step := range pending {
		for _, id := range step.dropsRetired {
			if !completed[id] {
				return fmt.Errorf("%w: %s/%s waits for %s", ErrRetirementOrder, step.Owner, step.ID, id)
			}
		}
	}
	return nil
}
