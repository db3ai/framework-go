package migrations

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// SchemaColumn is the physical storage declaration contributed by a model field.
// Default is an optional JSON scalar representing a literal SQL value.
type SchemaColumn struct {
	Name          string          `json:"name"`
	SQLType       string          `json:"type"`
	Nullable      bool            `json:"nullable"`
	AutoIncrement bool            `json:"autoIncrement,omitempty"`
	Charset       string          `json:"charset,omitempty"`
	Collation     string          `json:"collation,omitempty"`
	Default       json.RawMessage `json:"default,omitempty"`
	Comment       string          `json:"comment,omitempty"`
}

// SchemaIndex declares an ordered, named secondary index.
type SchemaIndex struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique,omitempty"`
	Vector  bool     `json:"vector,omitempty"`
}

// SchemaTable declares model-owned storage and the constraints required by migrations.
type SchemaTable struct {
	Name        string         `json:"name"`
	Columns     []SchemaColumn `json:"columns"`
	PrimaryKey  []string       `json:"primaryKey,omitempty"`
	Indexes     []SchemaIndex  `json:"indexes,omitempty"`
	ForeignKeys []ForeignKey   `json:"foreignKeys,omitempty"`
	Comment     string         `json:"comment,omitempty"`
}

// Snapshot is the versioned schema definition reviewed alongside authored migrations.
type Snapshot struct {
	Version int           `json:"version"`
	Tables  []SchemaTable `json:"tables"`
}

// NewSnapshot validates definitions and normalizes their ordering without consulting a database.
func NewSnapshot(tables ...SchemaTable) (Snapshot, error) {
	result := Snapshot{Version: 1, Tables: make([]SchemaTable, 0, len(tables))}
	names := make(map[string]bool)
	globalKeys := make(map[string]bool)
	for _, table := range tables {
		key := strings.ToLower(table.Name)
		if names[key] {
			return Snapshot{}, fmt.Errorf("duplicate schema table %q", table.Name)
		}
		names[key] = true
		normalized, err := normalizeTable(table)
		if err != nil {
			return Snapshot{}, fmt.Errorf("schema table %s: %w", table.Name, err)
		}
		for _, link := range normalized.ForeignKeys {
			key := strings.ToLower(link.Name)
			if globalKeys[key] {
				return Snapshot{}, fmt.Errorf("duplicate foreign key name %q", link.Name)
			}
			globalKeys[key] = true
		}
		result.Tables = append(result.Tables, normalized)
	}
	slices.SortFunc(result.Tables, func(a, b SchemaTable) int { return strings.Compare(a.Name, b.Name) })
	byName := tablesByName(result.Tables)
	for _, table := range result.Tables {
		local := columnsByName(table.Columns)
		for _, link := range table.ForeignKeys {
			target, owned := byName[link.TargetTable]
			if !owned {
				continue
			}
			reference, found := columnsByName(target.Columns)[link.TargetColumn]
			column := local[link.Column]
			if !found || reference.SQLType != column.SQLType || reference.Charset != column.Charset ||
				reference.Collation != column.Collation || !referencesKey(target, link.TargetColumn) {
				return Snapshot{}, fmt.Errorf("foreign key %s.%s requires a matching unique target column", table.Name, link.Name)
			}
		}
	}
	return result, nil
}

// ParseSnapshot reads a committed schema while rejecting unknown members and unsupported versions.
func ParseSnapshot(raw []byte) (Snapshot, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var snapshot Snapshot
	if !json.Valid(raw) {
		return Snapshot{}, errors.New("invalid schema snapshot JSON")
	}
	if err := decoder.Decode(&snapshot); err != nil {
		return Snapshot{}, err
	}
	return checkedSnapshot(snapshot)
}

// Hash commits to the precise version, normalized columns, indexes and foreign keys.
func (snapshot Snapshot) Hash() (string, error) {
	normalized, err := checkedSnapshot(snapshot)
	if err != nil {
		return "", err
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

// Requirements converts the snapshot to the runtime verifier's owned table definitions.
func (snapshot Snapshot) Requirements() ([]Table, error) {
	normalized, err := checkedSnapshot(snapshot)
	if err != nil {
		return nil, err
	}
	requirements := make([]Table, 0, len(normalized.Tables))
	for _, table := range normalized.Tables {
		result := Table{
			Name: table.Name, PrimaryKey: table.PrimaryKey, ForeignKeys: table.ForeignKeys,
			Definitions: table.Columns, Indexes: table.Indexes,
		}
		for _, column := range table.Columns {
			result.Columns = append(result.Columns, column.Name)
		}
		requirements = append(requirements, result)
	}
	return requirements, nil
}

// checkedSnapshot validates mutable public snapshot data before comparison or rendering.
func checkedSnapshot(snapshot Snapshot) (Snapshot, error) {
	if snapshot.Version != 1 {
		return Snapshot{}, fmt.Errorf("unsupported schema snapshot version %d", snapshot.Version)
	}
	return NewSnapshot(snapshot.Tables...)
}

// normalizeTable validates members, resolves constraint names, and copies mutable slices.
func normalizeTable(table SchemaTable) (SchemaTable, error) {
	if !validSchemaComment(table.Comment) {
		return SchemaTable{}, fmt.Errorf("table %s comment needs an authored migration", table.Name)
	}
	if !sqlName.MatchString(table.Name) || len(table.Columns) == 0 {
		return SchemaTable{}, errors.New("a table needs a name and declared columns")
	}
	result := SchemaTable{Name: table.Name, PrimaryKey: slices.Clone(table.PrimaryKey), Comment: table.Comment}
	seen := make(map[string]bool)
	var autoIncrement string
	for _, column := range table.Columns {
		if seen[strings.ToLower(column.Name)] {
			return SchemaTable{}, fmt.Errorf("duplicate column %q", column.Name)
		}
		normalized, err := normalizeColumn(column)
		if err != nil {
			return SchemaTable{}, err
		}
		if normalized.AutoIncrement {
			if autoIncrement != "" {
				return SchemaTable{}, errors.New("a table supports one auto-increment column")
			}
			autoIncrement = normalized.Name
		}
		result.Columns = append(result.Columns, normalized)
		seen[strings.ToLower(column.Name)] = true
	}
	columns := columnsByName(result.Columns)
	if err := validateColumns(result.PrimaryKey, columns); err != nil {
		return SchemaTable{}, err
	}
	for _, name := range result.PrimaryKey {
		if columns[name].Nullable {
			return SchemaTable{}, fmt.Errorf("primary key column %s cannot be nullable", name)
		}
		if vectorType.MatchString(columns[name].SQLType) {
			return SchemaTable{}, fmt.Errorf("vector column %s cannot be a primary key", name)
		}
	}
	indexNames := make(map[string]bool)
	for _, index := range table.Indexes {
		key := strings.ToLower(index.Name)
		if !sqlName.MatchString(index.Name) || key == "primary" || indexNames[key] || len(index.Columns) == 0 {
			return SchemaTable{}, fmt.Errorf("invalid schema index %q", index.Name)
		}
		if err := validateColumns(index.Columns, columns); err != nil {
			return SchemaTable{}, err
		}
		for _, name := range index.Columns {
			column := columns[name]
			if vectorType.MatchString(column.SQLType) != index.Vector ||
				(index.Vector && (index.Unique || len(index.Columns) != 1 || column.Nullable)) {
				return SchemaTable{}, fmt.Errorf("invalid vector index %s", index.Name)
			}
		}
		indexNames[key] = true
		index.Columns = slices.Clone(index.Columns)
		result.Indexes = append(result.Indexes, index)
	}
	if autoIncrement != "" && !leadsIndex(result, autoIncrement) {
		return SchemaTable{}, fmt.Errorf("auto-increment column %s must lead an index", autoIncrement)
	}
	for _, foreign := range table.ForeignKeys {
		if foreign.Name == "" {
			digest := sha256.Sum256([]byte(table.Name + "\x00" + foreign.Column + "\x00" + foreign.TargetTable + "\x00" + foreign.TargetColumn))
			foreign.Name = "db3_fk_" + hex.EncodeToString(digest[:12])
		}
		if foreign.OnDelete == "" {
			foreign.OnDelete = "RESTRICT"
		}
		if foreign.OnUpdate == "" {
			foreign.OnUpdate = "RESTRICT"
		}
		column, found := columns[foreign.Column]
		if !found || !sqlName.MatchString(foreign.Name) || !sqlName.MatchString(foreign.TargetTable) ||
			!sqlName.MatchString(foreign.TargetColumn) || !validAction(foreign.OnDelete) || !validAction(foreign.OnUpdate) ||
			(!column.Nullable && (foreign.OnDelete == "SET NULL" || foreign.OnUpdate == "SET NULL")) {
			return SchemaTable{}, fmt.Errorf("invalid foreign key on %s", foreign.Column)
		}
		result.ForeignKeys = append(result.ForeignKeys, foreign)
	}
	slices.SortFunc(result.Columns, func(a, b SchemaColumn) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(result.Indexes, func(a, b SchemaIndex) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(result.ForeignKeys, func(a, b ForeignKey) int { return strings.Compare(a.Name, b.Name) })
	return result, nil
}

// leadsIndex reports whether a column leads an index that can support auto-increment.
func leadsIndex(table SchemaTable, name string) bool {
	return len(table.PrimaryKey) > 0 && table.PrimaryKey[0] == name || slices.ContainsFunc(table.Indexes, func(index SchemaIndex) bool {
		return !index.Vector && len(index.Columns) > 0 && index.Columns[0] == name
	})
}

// validateColumns verifies ordered constraints reference distinct known columns.
func validateColumns(names []string, columns map[string]SchemaColumn) error {
	seen := make(map[string]bool)
	for _, name := range names {
		if _, ok := columns[name]; !ok || seen[name] {
			return fmt.Errorf("unknown or duplicate constraint column %q", name)
		}
		seen[name] = true
	}
	return nil
}

// referencesKey reports whether the named column is a single-column primary or unique key.
func referencesKey(table SchemaTable, column string) bool {
	if slices.Equal(table.PrimaryKey, []string{column}) {
		return true
	}
	for _, index := range table.Indexes {
		if index.Unique && slices.Equal(index.Columns, []string{column}) {
			return true
		}
	}
	return false
}

var boundedType = regexp.MustCompile(`^(char|varchar|binary|varbinary)\((0|[1-9][0-9]{0,4})\)$`)
var numberType = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)( unsigned)?$`)
var temporalType = regexp.MustCompile(`^(datetime|timestamp)(\([0-6]\))?$`)
var decimalType = regexp.MustCompile(`^decimal\(([1-9][0-9]?),([0-9]|[1-9][0-9])\)( unsigned)?$`)
var vectorType = regexp.MustCompile(`^vector\(([1-9][0-9]{0,4})\)$`)

// normalizeColumn accepts a bounded MariaDB type grammar and one typed literal default.
func normalizeColumn(column SchemaColumn) (SchemaColumn, error) {
	if !validSchemaComment(column.Comment) {
		return SchemaColumn{}, fmt.Errorf("column %s comment needs an authored migration", column.Name)
	}
	column.SQLType = strings.ToLower(strings.TrimSpace(column.SQLType))
	if column.SQLType == "datetime(0)" || column.SQLType == "timestamp(0)" {
		column.SQLType = strings.TrimSuffix(column.SQLType, "(0)")
	}
	if !sqlName.MatchString(column.Name) || !supportedType(column.SQLType) {
		return SchemaColumn{}, fmt.Errorf("invalid schema type %q for %s", column.SQLType, column.Name)
	}
	if column.AutoIncrement && (!numberType.MatchString(column.SQLType) || column.Nullable || len(column.Default) != 0) {
		return SchemaColumn{}, fmt.Errorf("auto-increment column %s requires a non-null integer without a default", column.Name)
	}
	if column.Charset != "" || column.Collation != "" {
		if !isText(column.SQLType) || !sqlName.MatchString(column.Charset) ||
			(column.Collation != "" && (!sqlName.MatchString(column.Collation) || !strings.HasPrefix(column.Collation, column.Charset+"_"))) {
			return SchemaColumn{}, fmt.Errorf("invalid character settings for column %s", column.Name)
		}
	}
	if len(column.Default) != 0 {
		if vectorType.MatchString(column.SQLType) {
			return SchemaColumn{}, fmt.Errorf("vector column %s requires a reviewed SQL default", column.Name)
		}
		canonical, err := normalizeDefault(column)
		if err != nil {
			return SchemaColumn{}, fmt.Errorf("column %s: %w", column.Name, err)
		}
		column.Default = canonical
	}
	return column, nil
}

// supportedType keeps SQL type rendering constrained to supported storage families.
func supportedType(value string) bool {
	if numberType.MatchString(value) || temporalType.MatchString(value) ||
		slices.Contains([]string{"date", "text", "tinytext", "mediumtext", "longtext", "json", "blob", "tinyblob", "mediumblob", "longblob"}, value) {
		return true
	}
	if parts := boundedType.FindStringSubmatch(value); parts != nil {
		size, _ := strconv.Atoi(parts[2])
		if size == 0 {
			return parts[1] == "varchar"
		}
		if parts[1] == "char" || parts[1] == "binary" {
			return size <= 255
		}
		return size <= 65535
	}
	if parts := decimalType.FindStringSubmatch(value); parts != nil {
		precision, _ := strconv.Atoi(parts[1])
		scale, _ := strconv.Atoi(parts[2])
		return precision <= 65 && scale <= min(precision, 38)
	}
	if parts := vectorType.FindStringSubmatch(value); parts != nil {
		size, _ := strconv.Atoi(parts[1])
		return size <= 16383
	}
	return false
}

// isText identifies the types that accept character set and collation declarations.
func isText(kind string) bool {
	return strings.HasPrefix(kind, "char(") || strings.HasPrefix(kind, "varchar(") || strings.HasSuffix(kind, "text")
}

// validAction lists the supported single-column referential actions.
func validAction(action string) bool {
	return slices.Contains([]string{"RESTRICT", "CASCADE", "SET NULL", "NO ACTION"}, action)
}

// columnsByName indexes validated columns for comparison and foreign key checks.
func columnsByName(columns []SchemaColumn) map[string]SchemaColumn {
	result := make(map[string]SchemaColumn, len(columns))
	for _, column := range columns {
		result[column.Name] = column
	}
	return result
}

// tablesByName indexes validated tables for deterministic comparison.
func tablesByName(tables []SchemaTable) map[string]SchemaTable {
	result := make(map[string]SchemaTable, len(tables))
	for _, table := range tables {
		result[table.Name] = table
	}
	return result
}
