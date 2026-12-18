package migrations

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// SchemaOptions provides explicit opt-ins for supported constraint and contract changes.
type SchemaOptions struct {
	AllowUniqueIndexes bool
	AllowDestructive   bool
	// Retire records supported removals while keeping their storage for the previous release.
	Retire bool
}

// SchemaChange describes a reviewed schema operation or the reason it needs authored SQL.
type SchemaChange struct {
	Operation string `json:"operation"`
	Table     string `json:"table"`
	Object    string `json:"object,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// SchemaReport describes the diff from one committed snapshot to another.
type SchemaReport struct {
	From         string         `json:"from"`
	To           string         `json:"to"`
	Phase        Phase          `json:"phase"`
	Changes      []SchemaChange `json:"changes"`
	Blocked      []SchemaChange `json:"blocked"`
	Retired      []SchemaChange `json:"retired,omitempty"`
	DropsRetired []string       `json:"dropsRetired,omitempty"`
}

// SchemaPlan holds validated statements and their review report.
type SchemaPlan struct {
	report     SchemaReport
	statements []string
}

type schemaBuilder struct {
	SchemaPlan
	options                                                    SchemaOptions
	dropForeign, dropIndex, alter, addIndex, addForeign, drops []string
}

// PlanSchema validates both snapshots and compares them without touching a database.
func PlanSchema(previous, desired Snapshot, options SchemaOptions) (SchemaPlan, error) {
	if options.Retire && options.AllowDestructive {
		return SchemaPlan{}, errors.New("choose staged retirement or immediate removal")
	}
	before, err := checkedSnapshot(previous)
	if err != nil {
		return SchemaPlan{}, fmt.Errorf("previous snapshot: %w", err)
	}
	after, err := checkedSnapshot(desired)
	if err != nil {
		return SchemaPlan{}, fmt.Errorf("desired snapshot: %w", err)
	}
	from, err := before.Hash()
	if err != nil {
		return SchemaPlan{}, err
	}
	to, err := after.Hash()
	if err != nil {
		return SchemaPlan{}, err
	}
	builder := schemaBuilder{options: options, SchemaPlan: SchemaPlan{report: SchemaReport{
		From: from, To: to, Phase: Expand, Changes: []SchemaChange{}, Blocked: []SchemaChange{},
	}}}
	builder.compare(before, after)
	builder.statements = slices.Concat(builder.dropForeign, builder.dropIndex, builder.alter, builder.addIndex, builder.addForeign, builder.drops)
	if len(builder.statements) == 0 && len(builder.report.Retired) > 0 {
		// A metadata-only retirement still needs an immutable applied ledger step.
		builder.statements = []string{"SELECT 1"}
	}
	return builder.SchemaPlan, nil
}

// Report returns independent review metadata without exposing the plan's executable state.
func (plan SchemaPlan) Report() SchemaReport {
	result := plan.report
	result.Changes = slices.Clone(result.Changes)
	result.Blocked = slices.Clone(result.Blocked)
	result.Retired = slices.Clone(result.Retired)
	result.DropsRetired = slices.Clone(result.DropsRetired)
	return result
}

// Statements returns the frozen MariaDB statements after every operation has been accepted.
func (plan SchemaPlan) Statements() ([]string, error) {
	if len(plan.report.Blocked) > 0 {
		first := plan.report.Blocked[0]
		return nil, fmt.Errorf("schema changes require review at %s.%s (%s): %s", first.Table, first.Object, first.Operation, first.Reason)
	}
	return slices.Clone(plan.statements), nil
}

// Migration freezes a complete reviewed plan as a forward-only ledger asset.
func (plan SchemaPlan) Migration(id string) (Migration, error) {
	sql, err := plan.Statements()
	if err != nil {
		return Migration{}, err
	}
	if len(sql) == 0 || !migrationID.MatchString(id) {
		return Migration{}, errors.New("a generated migration needs an ordered ID and pending schema changes")
	}
	return Migration{
		ID: id, Phase: plan.report.Phase, Up: sql,
		Retired: slices.Clone(plan.report.Retired), DropsRetired: slices.Clone(plan.report.DropsRetired),
	}, nil
}

// compare creates tables before foreign keys, and removes dependent constraints before their tables.
func (builder *schemaBuilder) compare(before, after Snapshot) {
	old := tablesByName(before.Tables)
	next := tablesByName(after.Tables)
	for _, table := range after.Tables {
		previous, existed := old[table.Name]
		if !existed {
			if slices.ContainsFunc(before.Tables, func(item SchemaTable) bool { return strings.EqualFold(item.Name, table.Name) }) {
				builder.block("rename_table", table.Name, "", "case-only name changes need authored SQL")
				continue
			}
			builder.enqueue(&builder.alter, "create_table", table.Name, "", createTableSQL(table))
			for _, link := range table.ForeignKeys {
				builder.addForeignKey(table.Name, link)
			}
			continue
		}
		builder.compareTable(previous, table, before, after)
	}
	for _, table := range before.Tables {
		if _, exists := next[table.Name]; exists {
			continue
		}
		if tableReferenced(after, table.Name, "") {
			builder.block("drop_table", table.Name, "", "a retained foreign key still references the table")
			continue
		}
		if slices.ContainsFunc(table.ForeignKeys, func(link ForeignKey) bool { return link.LegacyUnnamed }) {
			builder.block("drop_table", table.Name, "", "legacy unnamed foreign keys require an authored removal")
			continue
		}
		if builder.remove(&builder.drops, "drop_table", table.Name, "", "DROP TABLE "+quote(table.Name)) {
			for _, link := range table.ForeignKeys {
				builder.remove(&builder.dropForeign, "drop_foreign_key", table.Name, link.Name, tableAlter(table.Name)+"DROP FOREIGN KEY "+quote(link.Name))
			}
		}
	}
}

// compareTable handles changes to existing storage and records cases that need reviewed SQL.
func (builder *schemaBuilder) compareTable(old, next SchemaTable, before, after Snapshot) {
	prefix := tableAlter(next.Name)
	if old.Comment != next.Comment {
		builder.enqueue(&builder.alter, "change_table_comment", next.Name, "", prefix+"COMMENT="+schemaCommentSQL(next.Comment))
	}
	if !slices.Equal(old.PrimaryKey, next.PrimaryKey) {
		builder.block("change_primary_key", next.Name, "", "primary identity changes require authored SQL")
	}
	columns := columnsByName(old.Columns)
	desired := columnsByName(next.Columns)
	for _, column := range next.Columns {
		previous, exists := columns[column.Name]
		if !exists {
			if slices.ContainsFunc(old.Columns, func(item SchemaColumn) bool { return strings.EqualFold(item.Name, column.Name) }) {
				builder.block("rename_column", next.Name, column.Name, "case-only name changes need authored SQL")
				continue
			}
			if column.AutoIncrement {
				builder.block("add_column", next.Name, column.Name, "adding a generated key to an existing table requires authored SQL")
			} else if column.Nullable || len(column.Default) > 0 {
				builder.enqueue(&builder.alter, "add_column", next.Name, column.Name, prefix+"ADD COLUMN "+columnSQL(column))
			} else {
				builder.block("add_column", next.Name, column.Name, "existing rows need a nullable column or a static default")
			}
			continue
		}
		builder.compareColumn(old, next, previous, column, before, after)
	}
	for _, column := range old.Columns {
		if _, exists := desired[column.Name]; exists {
			continue
		}
		if tableReferenced(after, next.Name, column.Name) {
			builder.block("drop_column", next.Name, column.Name, "a retained foreign key still references the column")
			continue
		}
		if builder.remove(&builder.alter, "drop_column", next.Name, column.Name, prefix+"DROP COLUMN "+quote(column.Name)) &&
			builder.options.Retire && !column.Nullable && !column.AutoIncrement && column.Default == nil && !slices.Contains(old.PrimaryKey, column.Name) {
			column.Nullable = true
			builder.enqueue(&builder.alter, "modify_column", next.Name, column.Name, prefix+"MODIFY COLUMN "+columnSQL(column))
		}
	}
	builder.compareIndexes(old, next, after)
	builder.compareForeignKeys(old, next)
}

// compareColumn admits wider unconstrained values, relaxed nullability and static default changes.
func (builder *schemaBuilder) compareColumn(old, next SchemaTable, before, after SchemaColumn, oldSnapshot, newSnapshot Snapshot) {
	if before.AutoIncrement != after.AutoIncrement {
		builder.block("modify_column", next.Name, after.Name, "changing database key generation requires authored SQL")
		return
	}
	if before.Charset != after.Charset || before.Collation != after.Collation {
		builder.block("modify_column", next.Name, after.Name, "character setting changes require authored SQL")
		return
	}
	if before.Nullable && !after.Nullable {
		builder.block("modify_column", next.Name, after.Name, "existing rows need a data migration before making the column required")
		return
	}
	if before.SQLType != after.SQLType {
		if !widening(before.SQLType, after.SQLType) || columnConstrained(old, before.Name) ||
			columnConstrained(next, after.Name) || tableReferenced(oldSnapshot, old.Name, before.Name) || tableReferenced(newSnapshot, next.Name, after.Name) {
			builder.block("modify_column", next.Name, after.Name, "type changes must be unconstrained widenings")
			return
		}
	}
	prefix := tableAlter(next.Name)
	if before.SQLType != after.SQLType || before.Nullable != after.Nullable || before.Comment != after.Comment {
		builder.enqueue(&builder.alter, "modify_column", next.Name, after.Name, prefix+"MODIFY COLUMN "+columnSQL(after))
	} else if !bytes.Equal(before.Default, after.Default) {
		operation := " DROP DEFAULT"
		if after.Default != nil {
			operation = " SET DEFAULT " + defaultSQL(after.Default)
		}
		builder.enqueue(&builder.alter, "change_default", next.Name, after.Name, prefix+"ALTER COLUMN "+quote(after.Name)+operation)
	}
}

// compareIndexes keeps existing index definitions immutable and safely adds supported definitions.
func (builder *schemaBuilder) compareIndexes(old, next SchemaTable, snapshot Snapshot) {
	for _, index := range old.Indexes {
		other := slices.IndexFunc(next.Indexes, func(item SchemaIndex) bool { return item.Name == index.Name })
		if other < 0 {
			lead := index.Columns[0]
			if slices.ContainsFunc(old.Columns, func(column SchemaColumn) bool { return column.Name == lead && column.AutoIncrement }) &&
				(len(old.PrimaryKey) == 0 || old.PrimaryKey[0] != lead) {
				builder.block("drop_index", next.Name, index.Name, "an index supporting auto-increment requires an authored change")
				continue
			}
			local := slices.ContainsFunc(next.ForeignKeys, func(link ForeignKey) bool { return link.Column == lead })
			target := index.Unique && len(index.Columns) == 1 && tableReferenced(snapshot, next.Name, lead)
			if local || target {
				builder.block("drop_index", next.Name, index.Name, "a retained foreign key needs a reviewed index change")
				continue
			}
			builder.remove(&builder.dropIndex, "drop_index", next.Name, index.Name, tableAlter(next.Name)+"DROP INDEX "+quote(index.Name))
		} else if index.Unique != next.Indexes[other].Unique || index.Vector != next.Indexes[other].Vector ||
			!slices.Equal(index.Columns, next.Indexes[other].Columns) {
			builder.block("change_index", next.Name, index.Name, "replacing an existing index requires authored SQL")
		}
	}
	for _, index := range next.Indexes {
		if slices.ContainsFunc(old.Indexes, func(item SchemaIndex) bool { return item.Name == index.Name }) {
			continue
		}
		if index.Unique && !builder.options.AllowUniqueIndexes {
			builder.block("add_index", next.Name, index.Name, "a unique index needs an explicit grant after checking existing values")
			continue
		}
		builder.enqueue(&builder.addIndex, "add_index", next.Name, index.Name, tableAlter(next.Name)+"ADD "+indexSQL(index))
	}
}

// compareForeignKeys requires data-aware authored SQL to add or change an existing table's links.
func (builder *schemaBuilder) compareForeignKeys(old, next SchemaTable) {
	columns := columnsByName(next.Columns)
	for _, foreign := range old.ForeignKeys {
		other := slices.IndexFunc(next.ForeignKeys, func(item ForeignKey) bool { return item.Name == foreign.Name })
		if other < 0 {
			if foreign.LegacyUnnamed {
				builder.block("drop_foreign_key", next.Name, foreign.Name, "the live legacy constraint name requires an authored removal")
				continue
			}
			builder.remove(&builder.dropForeign, "drop_foreign_key", next.Name, foreign.Name, tableAlter(next.Name)+"DROP FOREIGN KEY "+quote(foreign.Name))
		} else if foreign != next.ForeignKeys[other] {
			builder.block("change_foreign_key", next.Name, foreign.Name, "foreign key changes need a reviewed application data migration")
		}
	}
	for _, foreign := range next.ForeignKeys {
		if !slices.ContainsFunc(old.ForeignKeys, func(item ForeignKey) bool { return item.Name == foreign.Name }) {
			existed := slices.ContainsFunc(old.Columns, func(column SchemaColumn) bool { return column.Name == foreign.Column })
			column := columns[foreign.Column]
			if !existed && column.Nullable && column.Default == nil {
				builder.addForeignKey(next.Name, foreign)
				continue
			}
			builder.block("add_foreign_key", next.Name, foreign.Name, "existing rows need a reviewed relationship migration")
		}
	}
}

// widening recognizes additions of storage capacity that leave existing text and values representable.
func widening(old, next string) bool {
	if a, b := boundedType.FindStringSubmatch(old), boundedType.FindStringSubmatch(next); a != nil && b != nil && a[1] == b[1] && a[1] == "varchar" {
		from, _ := strconv.Atoi(a[2])
		to, _ := strconv.Atoi(b[2])
		return from < to
	}
	for _, family := range [][]string{
		{"tinytext", "text", "mediumtext", "longtext"},
		{"tinyblob", "blob", "mediumblob", "longblob"},
		{"tinyint", "smallint", "mediumint", "int", "bigint"},
		{"tinyint unsigned", "smallint unsigned", "mediumint unsigned", "int unsigned", "bigint unsigned"},
	} {
		from, to := slices.Index(family, old), slices.Index(family, next)
		if from >= 0 && to > from {
			return true
		}
	}
	return false
}

// columnConstrained identifies local key uses that require a coordinated type migration.
func columnConstrained(table SchemaTable, name string) bool {
	if slices.Contains(table.PrimaryKey, name) {
		return true
	}
	for _, index := range table.Indexes {
		if slices.Contains(index.Columns, name) {
			return true
		}
	}
	return slices.ContainsFunc(table.ForeignKeys, func(link ForeignKey) bool { return link.Column == name })
}

// tableReferenced checks whether a declared relation still needs the table or column.
func tableReferenced(snapshot Snapshot, table, column string) bool {
	for _, candidate := range snapshot.Tables {
		for _, foreign := range candidate.ForeignKeys {
			if foreign.TargetTable == table && (column == "" || foreign.TargetColumn == column) {
				return true
			}
		}
	}
	return false
}

// tableAlter builds a prefix from validated table metadata.
func tableAlter(table string) string { return "ALTER TABLE " + quote(table) + " " }

// enqueue records an accepted operation and its ordered statement.
func (builder *schemaBuilder) enqueue(group *[]string, operation, table, object, sql string) {
	builder.report.Changes = append(builder.report.Changes, SchemaChange{Operation: operation, Table: table, Object: object})
	*group = append(*group, sql)
}

// block records the exact incompatible difference without emitting SQL for it.
func (builder *schemaBuilder) block(operation, table, object, reason string) {
	builder.report.Blocked = append(builder.report.Blocked, SchemaChange{Operation: operation, Table: table, Object: object, Reason: reason})
}

// remove either stages the removal or renders it under explicit contract permission.
func (builder *schemaBuilder) remove(group *[]string, operation, table, object, sql string) bool {
	if builder.options.Retire {
		builder.report.Retired = append(builder.report.Retired, SchemaChange{Operation: operation, Table: table, Object: object})
		return true
	}
	if !builder.options.AllowDestructive {
		builder.block(operation, table, object, "removal requires explicit contract permission")
		return false
	}
	builder.report.Phase = Contract
	builder.enqueue(group, operation, table, object, sql)
	return true
}

// addForeignKey schedules a new table's constraint after all table creation statements.
func (builder *schemaBuilder) addForeignKey(table string, link ForeignKey) {
	builder.enqueue(&builder.addForeign, "add_foreign_key", table, link.Name, tableAlter(table)+"ADD "+foreignSQL(link))
}
