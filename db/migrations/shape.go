package migrations

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Table describes the owned columns and referential rules a release needs to operate.
// Additional live tables and columns are allowed for gradual upgrades.
type Table struct {
	Name        string
	Columns     []string
	PrimaryKey  []string
	ForeignKeys []ForeignKey
	Definitions []SchemaColumn
	Indexes     []SchemaIndex
}

// ForeignKey requires a single-column relationship and its expected deletion action.
type ForeignKey struct {
	Name         string `json:"name,omitempty"`
	Column       string `json:"column"`
	TargetTable  string `json:"targetTable"`
	TargetColumn string `json:"targetColumn"`
	OnDelete     string `json:"onDelete"`
	OnUpdate     string `json:"onUpdate,omitempty"`
	// LegacyUnnamed accepts engine-assigned names for a pre-existing constraint with the same semantics.
	LegacyUnnamed bool `json:"legacyUnnamed,omitempty"`
}

var sqlName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,63}$`)

// RequireTable declares the named table's required columns as a space-delimited list.
func RequireTable(name, columns string) Table {
	return Table{Name: name, Columns: strings.Fields(columns)}
}

// copySchema validates and freezes the minimum model contract independently of SQL assets.
func copySchema(tables []Table) ([]Table, error) {
	result := make([]Table, 0, len(tables))
	seen := make(map[string]bool, len(tables))
	for _, table := range tables {
		if !sqlName.MatchString(table.Name) || len(table.Columns) == 0 || seen[strings.ToLower(table.Name)] {
			return nil, fmt.Errorf("invalid schema table %q", table.Name)
		}
		seen[strings.ToLower(table.Name)] = true
		for _, column := range table.Columns {
			if !sqlName.MatchString(column) {
				return nil, fmt.Errorf("invalid schema column %q", column)
			}
		}
		for _, column := range table.PrimaryKey {
			if !slices.Contains(table.Columns, column) {
				return nil, fmt.Errorf("primary key %s.%s must be a required column", table.Name, column)
			}
		}
		for _, link := range table.ForeignKeys {
			if !slices.Contains(table.Columns, link.Column) || !sqlName.MatchString(link.TargetTable) ||
				!sqlName.MatchString(link.TargetColumn) ||
				!validAction(link.OnDelete) || (link.OnUpdate != "" && !validAction(link.OnUpdate)) ||
				(link.Name != "" && !sqlName.MatchString(link.Name)) {
				return nil, fmt.Errorf("invalid foreign key on %s.%s", table.Name, link.Column)
			}
		}
		cloned := Table{
			Name: table.Name, Columns: slices.Clone(table.Columns),
			PrimaryKey: slices.Clone(table.PrimaryKey), ForeignKeys: slices.Clone(table.ForeignKeys),
		}
		for _, column := range table.Definitions {
			if !slices.Contains(table.Columns, column.Name) {
				return nil, fmt.Errorf("unknown typed column %s.%s", table.Name, column.Name)
			}
			normalized, err := normalizeColumn(column)
			if err != nil {
				return nil, err
			}
			cloned.Definitions = append(cloned.Definitions, normalized)
		}
		for _, index := range table.Indexes {
			if !sqlName.MatchString(index.Name) || len(index.Columns) == 0 {
				return nil, fmt.Errorf("invalid required index %s.%s", table.Name, index.Name)
			}
			for _, column := range index.Columns {
				if !slices.Contains(table.Columns, column) {
					return nil, fmt.Errorf("unknown index column %s.%s", table.Name, column)
				}
			}
			index.Columns = slices.Clone(index.Columns)
			cloned.Indexes = append(cloned.Indexes, index)
		}
		result = append(result, cloned)
	}
	return result, nil
}

// verifySchema reads the exact named columns and constraints without changing stored data.
func (set Set) verifySchema(ctx context.Context, conn *sql.Conn, allowExpansion bool) error {
	for _, table := range set.tables {
		if err := table.verify(ctx, conn, allowExpansion); err != nil {
			return fmt.Errorf("%w for %s/%s: %w", ErrSchema, set.owner, table.Name, err)
		}
	}
	return nil
}

// verify allows extra schema while checking the release's required column and key shape.
func (table Table) verify(ctx context.Context, conn *sql.Conn, allowExpansion bool) error {
	columns := make([]string, len(table.Columns))
	for index, column := range table.Columns {
		columns[index] = quote(column)
	}
	rows, err := conn.QueryContext(ctx, "SELECT "+strings.Join(columns, ",")+" FROM "+quote(table.Name)+" LIMIT 0")
	if err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(table.Definitions) > 0 {
		if err := table.verifyDefinitions(ctx, conn, allowExpansion); err != nil {
			return err
		}
	}
	if len(table.Indexes) > 0 {
		if err := table.verifyIndexes(ctx, conn); err != nil {
			return err
		}
	}
	if len(table.PrimaryKey) > 0 {
		if err := table.verifyPrimary(ctx, conn); err != nil {
			return err
		}
	}
	for _, link := range table.ForeignKeys {
		if err := link.verify(ctx, conn, table.Name); err != nil {
			return err
		}
	}
	return nil
}

// verifyPrimary checks the physical primary key columns in index order.
func (table Table) verifyPrimary(ctx context.Context, conn *sql.Conn) error {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME FROM information_schema.STATISTICS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND INDEX_NAME='PRIMARY' ORDER BY SEQ_IN_INDEX`, table.Name)
	if err != nil {
		return err
	}
	defer rows.Close()
	var actual []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		actual = append(actual, name)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !slices.Equal(actual, table.PrimaryKey) {
		return fmt.Errorf("expected primary key (%s)", strings.Join(table.PrimaryKey, ", "))
	}
	return nil
}

// verify tests the actual referential rule without relying on generated constraint names.
func (link ForeignKey) verify(ctx context.Context, conn *sql.Conn, table string) error {
	var exists bool
	name := link.Name
	if link.LegacyUnnamed {
		name = ""
	}
	err := conn.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM information_schema.KEY_COLUMN_USAGE k
		JOIN information_schema.REFERENTIAL_CONSTRAINTS r
			ON r.CONSTRAINT_SCHEMA=k.CONSTRAINT_SCHEMA AND r.TABLE_NAME=k.TABLE_NAME AND r.CONSTRAINT_NAME=k.CONSTRAINT_NAME
		WHERE k.TABLE_SCHEMA=DATABASE() AND k.TABLE_NAME=? AND k.COLUMN_NAME=?
			AND k.REFERENCED_TABLE_SCHEMA=DATABASE() AND k.REFERENCED_TABLE_NAME=? AND k.REFERENCED_COLUMN_NAME=?
			AND r.DELETE_RULE=? AND (?='' OR r.UPDATE_RULE=?) AND (?='' OR r.CONSTRAINT_NAME=?) AND 1=(
				SELECT COUNT(*) FROM information_schema.KEY_COLUMN_USAGE c
				WHERE c.CONSTRAINT_SCHEMA=k.CONSTRAINT_SCHEMA AND c.TABLE_NAME=k.TABLE_NAME AND c.CONSTRAINT_NAME=k.CONSTRAINT_NAME
			)
		)`, table, link.Column, link.TargetTable, link.TargetColumn, link.OnDelete,
		link.OnUpdate, link.OnUpdate, name, name).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("expected foreign key %s on %s referencing %s.%s with ON DELETE %s",
			name, link.Column, link.TargetTable, link.TargetColumn, link.OnDelete)
	}
	return nil
}

// quote quotes an identifier validated at manifest construction.
func quote(name string) string { return "`" + name + "`" }
