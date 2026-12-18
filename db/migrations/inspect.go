package migrations

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

type liveColumn struct {
	kind, nullable, extra, key string
	charset, collation         sql.NullString
	defaultValue               sql.NullString
}

// verifyDefinitions checks physical types, nullability and static defaults for model-sourced columns.
func (table Table) verifyDefinitions(ctx context.Context, conn *sql.Conn, allowExpansion bool) error {
	var engine string
	if err := conn.QueryRowContext(ctx, `SELECT ENGINE FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE'`, table.Name).Scan(&engine); err != nil {
		return err
	}
	if !strings.EqualFold(engine, "InnoDB") {
		return fmt.Errorf("expected an InnoDB table, found %s", engine)
	}
	actual, err := liveColumns(ctx, conn, table.Name)
	if err != nil {
		return err
	}
	for _, column := range table.Definitions {
		value, found := actual[column.Name]
		if !found || !value.matches(column, allowExpansion) {
			return fmt.Errorf("column %s differs from the model's %s definition", column.Name, column.SQLType)
		}
		if column.SQLType == "json" {
			if err := verifyJSON(ctx, conn, table.Name, column.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

// liveColumns loads one table's metadata without selecting application values.
func liveColumns(ctx context.Context, conn *sql.Conn, table string) (map[string]liveColumn, error) {
	rows, err := conn.QueryContext(ctx, `SELECT COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,EXTRA,COLUMN_KEY,CHARACTER_SET_NAME,COLLATION_NAME,COLUMN_DEFAULT
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=?`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make(map[string]liveColumn)
	for rows.Next() {
		var name string
		var column liveColumn
		if err := rows.Scan(&name, &column.kind, &column.nullable, &column.extra, &column.key, &column.charset, &column.collation, &column.defaultValue); err != nil {
			return nil, err
		}
		result[name] = column
	}
	return result, rows.Err()
}

var displayWidth = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)\([0-9]+\)( unsigned)?$`)

// matches compares the live definition and permits compatible widenings only under newer expand history.
func (live liveColumn) matches(column SchemaColumn, allowExpansion bool) bool {
	kind := displayWidth.ReplaceAllString(strings.ToLower(live.kind), "$1$2")
	if column.SQLType == "json" && kind == "longtext" {
		kind = "json"
	}
	typeMatches := kind == column.SQLType || (allowExpansion && widening(column.SQLType, kind))
	liveNullable := live.nullable == "YES"
	nullabilityMatches := liveNullable == column.Nullable || (allowExpansion && liveNullable)
	wantedExtra := ""
	if column.AutoIncrement {
		wantedExtra = "auto_increment"
	}
	if !typeMatches || !nullabilityMatches || live.extra != wantedExtra ||
		(column.Charset != "" && live.charset.String != column.Charset) ||
		(column.Collation != "" && live.collation.String != column.Collation) {
		return false
	}
	if !live.defaultValue.Valid || live.defaultValue.String == "NULL" {
		return column.Default == nil
	}
	if column.Default == nil {
		return false
	}
	raw := live.defaultValue.String
	var literal json.RawMessage
	if text, ok := unquoteMariaLiteral(raw); ok {
		literal, _ = json.Marshal(text)
	} else if numericLiteral.MatchString(raw) {
		literal = json.RawMessage(raw)
	} else {
		return false
	}
	observed := column
	observed.Default = literal
	canonical, err := normalizeDefault(observed)
	return err == nil && bytes.Equal(canonical, column.Default)
}

// unquoteMariaLiteral reads metadata's quoted literals without evaluating SQL expressions.
func unquoteMariaLiteral(raw string) (string, bool) {
	if len(raw) < 2 || raw[0] != '\'' || raw[len(raw)-1] != '\'' {
		return "", false
	}
	value := raw[1 : len(raw)-1]
	var text strings.Builder
	for index := 0; index < len(value); index++ {
		switch value[index] {
		case '\'':
			index++
			if index == len(value) || value[index] != '\'' {
				return "", false
			}
			text.WriteByte('\'')
		case '\\':
			index++
			if index == len(value) {
				return "", false
			}
			escape := value[index]
			if escape == '\\' || escape == '\'' {
				text.WriteByte(escape)
				continue
			}
			decoded, found := map[byte]byte{'0': 0, 'b': '\b', 'n': '\n', 'r': '\r', 't': '\t', 'Z': 26}[escape]
			if !found {
				return "", false
			}
			text.WriteByte(decoded)
		default:
			text.WriteByte(value[index])
		}
	}
	return text.String(), true
}

// verifyJSON requires MariaDB's validity check when it reports JSON as LONGTEXT.
func verifyJSON(ctx context.Context, conn *sql.Conn, table, column string) error {
	checks, err := liveCheckClauses(ctx, conn, table)
	if err != nil {
		return err
	}
	if checks[strings.ToLower(column)] {
		return nil
	}
	return fmt.Errorf("column %s is missing its JSON validity constraint", column)
}

var jsonValidityConstraint = regexp.MustCompile("(?i)^json_valid\\s*\\(\\s*(?:`((?:[^`]|``)+)`|([a-z_][a-z_0-9$]*))\\s*\\)$")

// liveCheckClauses identifies exact JSON validity constraints without running their expressions.
func liveCheckClauses(ctx context.Context, conn *sql.Conn, table string) (map[string]bool, error) {
	rows, err := conn.QueryContext(ctx, `SELECT CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS
		WHERE CONSTRAINT_SCHEMA=DATABASE() AND BINARY TABLE_NAME=?`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	checks := make(map[string]bool)
	for rows.Next() {
		var clause string
		if err := rows.Scan(&clause); err != nil {
			return nil, err
		}
		normalized := strings.TrimSpace(clause)
		for strings.HasPrefix(normalized, "(") && strings.HasSuffix(normalized, ")") {
			normalized = strings.TrimSpace(normalized[1 : len(normalized)-1])
		}
		if match := jsonValidityConstraint.FindStringSubmatch(normalized); match != nil {
			name := strings.ReplaceAll(match[1], "``", "`") + match[2]
			checks[strings.ToLower(name)] = true
		}
	}
	return checks, rows.Err()
}

type liveIndex struct {
	columns []string
	orders  []string
	unique  bool
	btree   bool
	hash    bool
	vector  bool
}

// verifyIndexes checks named required indexes using their actual order, uniqueness, and full-column definitions.
func (table Table) verifyIndexes(ctx context.Context, conn *sql.Conn) error {
	actual, err := liveIndexes(ctx, conn, table.Name)
	if err != nil {
		return err
	}
	for _, index := range table.Indexes {
		value, exists := actual[index.Name]
		ascending := !slices.ContainsFunc(value.orders, func(order string) bool { return order != "asc" })
		normal := (value.btree && ascending) || value.hash
		if !exists || (index.Vector && !value.vector) || (!index.Vector && !normal) ||
			value.unique != index.Unique || !slices.Equal(value.columns, index.Columns) {
			return fmt.Errorf("index %s differs from the model definition", index.Name)
		}
	}
	return nil
}

// liveIndexes loads ordered, full-column index metadata for both release guards and catalog inspection.
func liveIndexes(ctx context.Context, conn *sql.Conn, table string) (map[string]liveIndex, error) {
	rows, err := conn.QueryContext(ctx, `SELECT INDEX_NAME,COLUMN_NAME,NON_UNIQUE,INDEX_TYPE,SUB_PART,COLLATION
		FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND BINARY TABLE_NAME=? ORDER BY INDEX_NAME,SEQ_IN_INDEX`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	actual := make(map[string]liveIndex)
	for rows.Next() {
		var name string
		var column, order sql.NullString
		var nonUnique int
		var family string
		var part sql.NullInt64
		if err := rows.Scan(&name, &column, &nonUnique, &family, &part, &order); err != nil {
			return nil, err
		}
		item, exists := actual[name]
		if !exists {
			item = liveIndex{unique: nonUnique == 0, btree: true, hash: true, vector: true}
		}
		item.btree = item.btree && family == "BTREE" && !part.Valid && column.Valid
		item.hash = item.hash && family == "HASH" && nonUnique == 0 && !part.Valid && column.Valid
		item.vector = item.vector && family == "VECTOR" && !part.Valid && column.Valid
		item.columns = append(item.columns, column.String)
		direction := ""
		// The catalog can report A for a hash key, which has no sort direction.
		if family != "HASH" {
			switch order.String {
			case "A":
				direction = "asc"
			case "D":
				direction = "desc"
			}
		}
		item.orders = append(item.orders, direction)
		actual[name] = item
	}
	return actual, rows.Err()
}
