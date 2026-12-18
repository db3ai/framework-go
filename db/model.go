package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/validation"
)

var columnIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
var logicalIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Connection is the explicit SQL boundary shared by a pool and a transaction.
// A model created or queried on a transaction keeps that same connection.
type Connection interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// BoundField owns each record's separate assignment, SQL and display state.
type BoundField interface {
	Set(any) error
	sql.Scanner
	Prepare(context.Context) (driver.Value, error)
	Saved()
	Display() (value any, visible bool)
}

// FieldValidator checks bound values without preparing SQL or changing record state.
// A bound field can implement it to participate in record validation before writes.
type FieldValidator interface {
	Validate() error
}

// Field describes column ownership and how to bind independent field state.
// Filter is optional. Omit it for fields such as passwords that cannot be queried.
type Field struct {
	Name    string
	Column  string
	Bind    func() BoundField
	Filter  func(any) (driver.Value, error)
	Default func() (any, error)
	Storage migrations.SchemaColumn
	// Settings adds the field's presentation metadata for the database editor.
	Settings FieldSetting

	omitSettings        bool
	omitProjection      bool
	explicitSelection   bool
	databaseULID        bool
	password            bool
	timestamp           TimestampGeneration
	allowTimestampInput bool
	nullableTimestamp   bool
	link                *linkDefinition
	vector              *VectorOptions
	encryptedJSON       *encryptedJSONDefinition
	requestRules        []validation.Rule
}

// Hidden excludes an application field from ordinary record JSON while retaining trusted field access.
func (field Field) Hidden() Field {
	field.omitProjection = true
	return field
}

// ModelOptions names the table, primary field, request allowlist and optional deletion marker.
type ModelOptions struct {
	Table      string
	Primary    string
	Fields     []Field
	Fillable   []string
	SoftDelete string
	// LabelFields names the logical fields used to identify rows in the database editor.
	LabelFields []string
	// Indexes and ForeignKeys address this model's local fields by logical name.
	Indexes     []migrations.SchemaIndex
	ForeignKeys []migrations.ForeignKey
}

// Model is immutable SQL and field metadata shared by independent records.
type Model struct {
	table       string
	fields      []Field
	index       map[string]int
	key         int
	fillable    map[int]bool
	softDelete  int
	indexes     []migrations.SchemaIndex
	foreign     []migrations.ForeignKey
	labelFields []string
}

// DefineModel validates logical names, column ownership, fillable fields and lifecycle metadata.
func DefineModel(options ModelOptions) (*Model, error) {
	if !columnIdentifier.MatchString(options.Table) || len(options.Fields) == 0 {
		return nil, errors.New("a model needs a valid table and fields")
	}
	model := &Model{
		table: options.Table, fields: append([]Field(nil), options.Fields...),
		index: make(map[string]int), fillable: make(map[int]bool), softDelete: -1,
		foreign:     slices.Clone(options.ForeignKeys),
		labelFields: slices.Clone(options.LabelFields),
	}
	for _, index := range options.Indexes {
		index.Columns = slices.Clone(index.Columns)
		model.indexes = append(model.indexes, index)
	}
	columns := make(map[string]bool)
	for index, field := range model.fields {
		if field.Column == "" {
			field.Column = field.Name
		}
		if field.encryptedJSON != nil {
			bind, err := field.encryptedJSON.bind(model.table, field)
			if err != nil {
				return nil, err
			}
			field.Bind = bind
		}
		if field.password && (field.Default != nil || len(field.Storage.Default) != 0) {
			return nil, fmt.Errorf("password field %q cannot define a default", field.Name)
		}
		column := strings.ToLower(field.Column)
		_, duplicate := model.index[field.Name]
		if !logicalIdentifier.MatchString(field.Name) || !columnIdentifier.MatchString(field.Column) ||
			field.Bind == nil || field.timestamp > UpdateTime || duplicate || columns[column] {
			return nil, fmt.Errorf("invalid field definition for %q", field.Name)
		}
		if field.link != nil && field.link.target == nil {
			return nil, fmt.Errorf("link field %q requires a target model resolver", field.Name)
		}
		if field.Storage.AutoIncrement && field.Name != options.Primary {
			return nil, fmt.Errorf("auto-increment field %q must be the model's primary key", field.Name)
		}
		field.Storage.Default = slices.Clone(field.Storage.Default)
		field.Settings = field.Settings.clone()
		model.fields[index] = field
		model.index[field.Name] = index
		columns[column] = true
	}
	key, ok := model.index[options.Primary]
	if !ok || model.fields[key].Filter == nil || model.fields[key].timestamp != ManualTime || model.fields[key].link != nil {
		return nil, errors.New("the primary field must be a queryable scalar")
	}
	model.key = key
	if options.SoftDelete != "" {
		index, ok := model.index[options.SoftDelete]
		if !ok || index == key || !model.fields[index].nullableTimestamp ||
			model.fields[index].timestamp != ManualTime || model.fields[index].Default != nil {
			return nil, errors.New("soft deletion requires a nullable manual timestamp without a default")
		}
		model.softDelete = index
	}
	for _, name := range options.Fillable {
		index, ok := model.index[name]
		if !ok || index == key || index == model.softDelete || !model.fields[index].acceptsTimestampInput() {
			return nil, fmt.Errorf("invalid request field %q", name)
		}
		model.fillable[index] = true
	}
	return model, nil
}

// New binds a new record and its independent defaults. It issues no SQL.
func (model *Model) New(conn Connection) (*Record, error) {
	record := model.bind(conn)
	for index, spec := range model.fields {
		if spec.Default == nil {
			continue
		}
		defaultValue, err := spec.Default()
		if err != nil {
			return nil, err
		}
		if err := record.set(index, defaultValue); err != nil {
			return nil, err
		}
	}
	return record, nil
}

// Query starts a reusable query on the supplied pool or explicit transaction.
func (model *Model) Query(conn Connection) Query {
	query := Query{model: model, conn: conn}
	if conn == nil {
		query.err = errors.New("records require an SQL connection")
	}
	return query
}

// bind reserves independent record slots. Projections bind only the returned fields.
func (model *Model) bind(conn Connection) *Record {
	return &Record{model: model, conn: conn, fields: make([]recordField, len(model.fields))}
}

// Transaction executes work on one explicit connection and rolls back on error or panic.
func Transaction(ctx context.Context, pool *sql.DB, work func(*sql.Tx) error) error {
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// identifier quotes a validated physical table or column name for MariaDB.
func identifier(name string) string { return "`" + name + "`" }
