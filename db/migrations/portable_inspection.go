package migrations

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// InspectionSnapshot is the portable, version-one model-owned catalog format.
type InspectionSnapshot struct {
	FormatVersion int               `json:"formatVersion"`
	Dialect       string            `json:"dialect"`
	Tables        []InspectionTable `json:"tables"`
}

// InspectionTable names a base table and the version-one objects the model owns.
type InspectionTable struct {
	Name        string                 `json:"name"`
	Comment     *string                `json:"comment"`
	Columns     []InspectionColumn     `json:"columns"`
	Indexes     []InspectionIndex      `json:"indexes"`
	ForeignKeys []InspectionForeignKey `json:"foreignKeys"`
}

// InspectionColumn records a normalized physical column and its optional static JSON default.
type InspectionColumn struct {
	Name     string          `json:"name"`
	Type     string          `json:"type"`
	Nullable bool            `json:"nullable"`
	Primary  bool            `json:"primary"`
	Unique   bool            `json:"unique"`
	Default  json.RawMessage `json:"default,omitempty"`
	Comment  *string         `json:"comment"`
}

// InspectionIndexColumn names an index member and its explicitly requested ordering.
type InspectionIndexColumn struct {
	Name  string `json:"name"`
	Order string `json:"order,omitempty"`
}

// InspectionIndex describes a named full-column normal or vector index.
type InspectionIndex struct {
	Name    string                  `json:"name"`
	Columns []InspectionIndexColumn `json:"columns"`
	Unique  bool                    `json:"unique"`
	Type    string                  `json:"type"`
}

// InspectionForeignKey records a named single-column reference in the configured database.
type InspectionForeignKey struct {
	Name             string `json:"name"`
	Column           string `json:"column"`
	ReferencesTable  string `json:"referencesTable"`
	ReferencesColumn string `json:"referencesColumn"`
	OnDelete         string `json:"onDelete,omitempty"`
	OnUpdate         string `json:"onUpdate,omitempty"`
}

// InspectionReport returns the observed catalog and the two portable comparison results.
type InspectionReport struct {
	SchemaMatches bool               `json:"schemaMatches"`
	Compatible    bool               `json:"compatible"`
	Observed      InspectionSnapshot `json:"observed"`
}

// InspectSchema reads MariaDB metadata for the named model requirements without changing application data.
// Copying the requested snapshot allows stable sorting and compatibility evaluation without mutating the caller's data.
func InspectSchema(ctx context.Context, pool *sql.DB, wanted InspectionSnapshot) (InspectionReport, error) {
	conn, err := pool.Conn(ctx)
	if err != nil {
		return InspectionReport{}, err
	}
	defer conn.Close()
	return inspectSchemaOn(ctx, conn, wanted)
}

// inspectSchemaOn reuses the maintenance session when inspection proves a ledger change.
func inspectSchemaOn(ctx context.Context, conn *sql.Conn, wanted InspectionSnapshot) (InspectionReport, error) {
	if wanted.FormatVersion != 1 || wanted.Dialect != "mariadb" || wanted.Tables == nil {
		return InspectionReport{}, errors.New("expected a version-one MariaDB schema snapshot")
	}
	var server string
	if err := conn.QueryRowContext(ctx, "SELECT VERSION()").Scan(&server); err != nil {
		return InspectionReport{}, err
	}
	if !strings.Contains(strings.ToLower(server), "mariadb") {
		return InspectionReport{}, errors.New("automatic database schema inspection requires MariaDB")
	}
	desired, err := orderedInspectionSnapshot(wanted)
	if err != nil {
		return InspectionReport{}, err
	}
	observed := InspectionSnapshot{FormatVersion: 1, Dialect: "mariadb", Tables: make([]InspectionTable, 0, len(desired.Tables))}
	for _, table := range desired.Tables {
		var exists bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(
			SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()
				AND BINARY TABLE_NAME=? AND TABLE_TYPE='BASE TABLE')`, table.Name).Scan(&exists); err != nil {
			return InspectionReport{}, err
		}
		if !exists {
			continue
		}
		found, err := inspectPortableTable(ctx, conn, table)
		if err != nil {
			return InspectionReport{}, fmt.Errorf("inspect table %q: %w", table.Name, err)
		}
		observed.Tables = append(observed.Tables, found)
	}
	exact := reflect.DeepEqual(desired, observed)
	for _, table := range observed.Tables {
		position, found := slices.BinarySearchFunc(desired.Tables, table.Name, func(item InspectionTable, name string) int {
			return strings.Compare(item.Name, name)
		})
		if !found {
			continue
		}
		columns := desired.Tables[position].Columns
		for _, column := range table.Columns {
			index, found := slices.BinarySearchFunc(columns, column.Name, func(item InspectionColumn, name string) int {
				return strings.Compare(item.Name, name)
			})
			if found && column.Nullable {
				columns[index].Nullable = true
			}
		}
	}
	return InspectionReport{SchemaMatches: exact, Compatible: reflect.DeepEqual(desired, observed), Observed: observed}, nil
}

// orderedInspectionSnapshot canonicalizes named collections and JSON defaults for stable comparison.
func orderedInspectionSnapshot(wanted InspectionSnapshot) (InspectionSnapshot, error) {
	wanted.Tables = slices.Clone(wanted.Tables)
	slices.SortFunc(wanted.Tables, func(left, right InspectionTable) int { return strings.Compare(left.Name, right.Name) })
	for index, table := range wanted.Tables {
		table.Columns = append([]InspectionColumn{}, table.Columns...)
		table.Indexes = append([]InspectionIndex{}, table.Indexes...)
		table.ForeignKeys = append([]InspectionForeignKey{}, table.ForeignKeys...)
		slices.SortFunc(table.Columns, func(left, right InspectionColumn) int { return strings.Compare(left.Name, right.Name) })
		slices.SortFunc(table.Indexes, func(left, right InspectionIndex) int { return strings.Compare(left.Name, right.Name) })
		slices.SortFunc(table.ForeignKeys, func(left, right InspectionForeignKey) int { return strings.Compare(left.Name, right.Name) })
		for position, column := range table.Columns {
			if len(column.Default) == 0 {
				continue
			}
			var value any
			if err := json.Unmarshal(column.Default, &value); err != nil {
				return InspectionSnapshot{}, fmt.Errorf("invalid JSON default for %s.%s: %w", table.Name, column.Name, err)
			}
			literal, err := json.Marshal(value)
			if err != nil {
				return InspectionSnapshot{}, err
			}
			table.Columns[position].Default = literal
		}
		wanted.Tables[index] = table
	}
	return wanted, nil
}

// inspectPortableTable projects only the requested objects from one base table's catalog.
func inspectPortableTable(ctx context.Context, conn *sql.Conn, desired InspectionTable) (InspectionTable, error) {
	columns, err := liveColumns(ctx, conn, desired.Name)
	if err != nil {
		return InspectionTable{}, err
	}
	indexes, err := liveIndexes(ctx, conn, desired.Name)
	if err != nil {
		return InspectionTable{}, err
	}
	checks, err := liveCheckClauses(ctx, conn, desired.Name)
	if err != nil {
		return InspectionTable{}, err
	}
	keys, err := liveInspectionForeignKeys(ctx, conn, desired.Name)
	if err != nil {
		return InspectionTable{}, err
	}
	observed := InspectionTable{
		Name: desired.Name, Comment: desired.Comment,
		Columns: []InspectionColumn{}, Indexes: []InspectionIndex{}, ForeignKeys: []InspectionForeignKey{},
	}
	uniqueColumns := make(map[string]bool)
	for name, index := range indexes {
		if name != "PRIMARY" && index.unique && (index.btree || index.hash || index.vector) && len(index.columns) == 1 {
			uniqueColumns[index.columns[0]] = true
		}
	}
	for _, column := range desired.Columns {
		live, found := columns[column.Name]
		if !found {
			continue
		}
		kind := portableColumnType(live.kind, live.extra)
		if column.Type == "json" && kind == "longtext" && checks[strings.ToLower(column.Name)] {
			kind = "json"
		}
		observed.Columns = append(observed.Columns, InspectionColumn{
			Name: column.Name, Type: kind, Nullable: live.nullable == "YES", Primary: live.key == "PRI",
			Unique: uniqueColumns[column.Name], Default: portableDefault(live.defaultValue, column.Default),
			Comment: column.Comment,
		})
	}
	for _, index := range desired.Indexes {
		live, found := indexes[index.Name]
		if !found || (!live.btree && !live.hash && !live.vector) {
			continue
		}
		kind := "normal"
		if live.vector {
			kind = "vector"
		}
		value := InspectionIndex{Name: index.Name, Unique: live.unique, Type: kind, Columns: make([]InspectionIndexColumn, len(live.columns))}
		for position, name := range live.columns {
			value.Columns[position].Name = name
			if position < len(index.Columns) && index.Columns[position].Order != "" {
				value.Columns[position].Order = live.orders[position]
			}
		}
		observed.Indexes = append(observed.Indexes, value)
	}
	for _, key := range desired.ForeignKeys {
		live, found := matchingInspectionKey(keys, key)
		if !found {
			continue
		}
		live.Name = key.Name
		if key.OnDelete == "" {
			live.OnDelete = ""
		}
		if key.OnUpdate == "" {
			live.OnUpdate = ""
		}
		observed.ForeignKeys = append(observed.ForeignKeys, live)
	}
	return observed, nil
}

// matchingInspectionKey accepts a single structurally matching unnamed legacy constraint.
func matchingInspectionKey(keys map[string][]InspectionForeignKey, wanted InspectionForeignKey) (InspectionForeignKey, bool) {
	if wanted.Name != "" {
		if items := keys[wanted.Name]; len(items) == 1 {
			return items[0], true
		}
		return InspectionForeignKey{}, false
	}
	var match InspectionForeignKey
	for _, items := range keys {
		if len(items) != 1 || items[0].Column != wanted.Column || items[0].ReferencesTable != wanted.ReferencesTable ||
			items[0].ReferencesColumn != wanted.ReferencesColumn {
			continue
		}
		if match.Name != "" {
			return InspectionForeignKey{}, false
		}
		match = items[0]
	}
	return match, match.Name != ""
}

var portableIntegerWidth = regexp.MustCompile(`\b(bigint|int|mediumint|smallint)\([0-9]+\)`)
var portableBooleanType = regexp.MustCompile(`\bboolean\b`)

// portableColumnType normalizes MariaDB type spelling and includes the auto-increment attribute.
func portableColumnType(raw, extra string) string {
	kind := strings.Join(strings.Fields(strings.ToLower(raw)), " ")
	kind = portableIntegerWidth.ReplaceAllString(portableBooleanType.ReplaceAllString(kind, "tinyint(1)"), "$1")
	if strings.Contains(strings.ToLower(extra), "auto_increment") && !strings.Contains(kind, "auto_increment") {
		kind += " auto_increment"
	}
	return kind
}

// portableDefault preserves default presence and decodes catalog literals using the declared JSON value type.
func portableDefault(raw sql.NullString, desired json.RawMessage) json.RawMessage {
	if !raw.Valid || strings.EqualFold(strings.TrimSpace(raw.String), "NULL") {
		if string(desired) == "null" {
			return json.RawMessage("null")
		}
		return nil
	}
	text := raw.String
	if decoded, valid := unquoteMariaLiteral(text); valid {
		text = decoded
	}
	var hint any
	if len(desired) > 0 {
		_ = json.Unmarshal(desired, &hint)
	}
	var value any = text
	switch hint.(type) {
	case bool:
		switch text {
		case "1":
			value = true
		case "0":
			value = false
		}
	case float64:
		if number, err := strconv.ParseFloat(strings.TrimSpace(text), 64); err == nil {
			if literal, err := json.Marshal(number); err == nil {
				return literal
			}
		}
	case []any, map[string]any:
		var decoded any
		if json.Unmarshal([]byte(text), &decoded) == nil {
			value = decoded
		}
	}
	literal, err := json.Marshal(value)
	if err != nil {
		literal, _ = json.Marshal(text)
	}
	return literal
}

// liveInspectionForeignKeys groups same-database references to detect composite constraints.
func liveInspectionForeignKeys(ctx context.Context, conn *sql.Conn, table string) (map[string][]InspectionForeignKey, error) {
	rows, err := conn.QueryContext(ctx, `SELECT k.CONSTRAINT_NAME,k.COLUMN_NAME,k.REFERENCED_TABLE_NAME,k.REFERENCED_COLUMN_NAME,r.DELETE_RULE,r.UPDATE_RULE
		FROM information_schema.KEY_COLUMN_USAGE k
		JOIN information_schema.REFERENTIAL_CONSTRAINTS r
			ON r.CONSTRAINT_SCHEMA=k.CONSTRAINT_SCHEMA AND r.TABLE_NAME=k.TABLE_NAME AND r.CONSTRAINT_NAME=k.CONSTRAINT_NAME
		WHERE k.CONSTRAINT_SCHEMA=DATABASE() AND k.REFERENCED_TABLE_SCHEMA=DATABASE() AND BINARY k.TABLE_NAME=?`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	keys := make(map[string][]InspectionForeignKey)
	for rows.Next() {
		var key InspectionForeignKey
		if err := rows.Scan(&key.Name, &key.Column, &key.ReferencesTable, &key.ReferencesColumn, &key.OnDelete, &key.OnUpdate); err != nil {
			return nil, err
		}
		key.OnDelete, key.OnUpdate = portableForeignKeyAction(key.OnDelete), portableForeignKeyAction(key.OnUpdate)
		keys[key.Name] = append(keys[key.Name], key)
	}
	return keys, rows.Err()
}

// portableForeignKeyAction maps catalog actions to the version-one contract.
func portableForeignKeyAction(action string) string {
	switch action = strings.ToUpper(strings.TrimSpace(action)); action {
	case "CASCADE", "RESTRICT", "SET NULL", "NO ACTION":
		return action
	default:
		return "NO ACTION"
	}
}
