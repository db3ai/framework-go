package db

import (
	"context"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"io"
	"reflect"
	"sync"
	"time"
)

type queryConnector struct {
	driver.Connector
	monitor *QueryMonitor
}

// MonitorConnector observes all SQL issued through the resulting database/sql pool, including prepared operations.
func MonitorConnector(connector driver.Connector, monitor *QueryMonitor) driver.Connector {
	if monitor == nil {
		return connector
	}
	return queryConnector{Connector: connector, monitor: monitor}
}

// Connect leaves connection initialization to the driver and instruments the resulting session.
func (connector queryConnector) Connect(ctx context.Context) (driver.Conn, error) {
	connection, err := connector.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &queryConnection{Conn: connection, monitor: connector.monitor, id: connector.monitor.id()}, nil
}

type queryConnection struct {
	driver.Conn
	monitor *QueryMonitor
	id      string
	// database/sql serializes use of a physical connection and its owned transaction.
	transaction string
}

// completion captures the statement, timing and active transaction at driver admission.
func (conn *queryConnection) completion(ctx context.Context, sql string, values []driver.NamedValue) func(error) {
	start, transaction := time.Now(), conn.transaction
	var bindings []any
	if conn.monitor.options.IncludeBindings && len(values) > 0 {
		bindings = make([]any, len(values))
		for index, value := range values {
			if raw, ok := value.Value.([]byte); ok {
				bindings[index] = base64.StdEncoding.EncodeToString(raw)
			} else {
				bindings[index] = value.Value
			}
		}
	}
	return func(err error) { conn.monitor.complete(ctx, start, sql, conn.id, transaction, bindings, err) }
}

// ExecContext preserves the driver's native execution or its prepared-statement fallback.
func (conn *queryConnection) ExecContext(ctx context.Context, sql string, values []driver.NamedValue) (driver.Result, error) {
	executor, ok := conn.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	finish := conn.completion(ctx, sql, values)
	result, err := executor.ExecContext(ctx, sql, values)
	finish(err)
	return result, err
}

// QueryContext measures metadata and row delivery, including errors after query execution starts.
func (conn *queryConnection) QueryContext(ctx context.Context, sql string, values []driver.NamedValue) (driver.Rows, error) {
	executor, ok := conn.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	finish := conn.completion(ctx, sql, values)
	rows, err := executor.QueryContext(ctx, sql, values)
	return observeRows(rows, err, finish)
}

// Prepare delegates statement allocation and observes later executions.
func (conn *queryConnection) Prepare(sql string) (driver.Stmt, error) {
	return conn.PrepareContext(context.Background(), sql)
}

// PrepareContext preserves cancellation and reports server preparation errors once.
func (conn *queryConnection) PrepareContext(ctx context.Context, sql string) (driver.Stmt, error) {
	finish := conn.completion(ctx, sql, nil)
	var statement driver.Stmt
	var err error
	if preparer, ok := conn.Conn.(driver.ConnPrepareContext); ok {
		statement, err = preparer.PrepareContext(ctx, sql)
	} else {
		statement, err = conn.Conn.Prepare(sql)
	}
	if err != nil {
		finish(err)
		return nil, err
	}
	return &queryStatement{Stmt: statement, conn: conn, sql: sql}, nil
}

// Begin keeps legacy caller transactions associated with their statements.
func (conn *queryConnection) Begin() (driver.Tx, error) {
	return conn.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx retains driver isolation and read-only semantics for monitored transactions.
func (conn *queryConnection) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	var tx driver.Tx
	var err error
	if opener, ok := conn.Conn.(driver.ConnBeginTx); ok {
		tx, err = opener.BeginTx(ctx, options)
	} else if options.Isolation != driver.IsolationLevel(0) || options.ReadOnly {
		return nil, errors.New("database driver does not support these transaction options")
	} else {
		tx, err = conn.Conn.Begin()
	}
	if err != nil {
		return nil, err
	}
	conn.transaction = conn.monitor.id()
	return &queryTransaction{Tx: tx, conn: conn}, nil
}

// Ping retains the driver's readiness and reconnect behavior.
func (conn *queryConnection) Ping(ctx context.Context) error {
	if pinger, ok := conn.Conn.(driver.Pinger); ok {
		return pinger.Ping(ctx)
	}
	return ctx.Err()
}

// ResetSession allows the driver to reject or recycle the physical session.
func (conn *queryConnection) ResetSession(ctx context.Context) error {
	if resetter, ok := conn.Conn.(driver.SessionResetter); ok {
		return resetter.ResetSession(ctx)
	}
	return nil
}

// IsValid delegates pooled session health checks.
func (conn *queryConnection) IsValid() bool {
	validator, ok := conn.Conn.(driver.Validator)
	return !ok || validator.IsValid()
}

// CheckNamedValue preserves native MariaDB parameter conversion.
func (conn *queryConnection) CheckNamedValue(value *driver.NamedValue) error {
	if checker, ok := conn.Conn.(driver.NamedValueChecker); ok {
		return checker.CheckNamedValue(value)
	}
	return driver.ErrSkip
}

type queryTransaction struct {
	driver.Tx
	conn *queryConnection
}

// Commit clears the connection's transaction identity before it returns to the pool.
func (tx *queryTransaction) Commit() error {
	defer func() { tx.conn.transaction = "" }()
	return tx.Tx.Commit()
}

// Rollback clears the transaction identity for the next borrower.
func (tx *queryTransaction) Rollback() error {
	defer func() { tx.conn.transaction = "" }()
	return tx.Tx.Rollback()
}

type queryStatement struct {
	driver.Stmt
	conn *queryConnection
	sql  string
}

// Exec delegates positional prepared execution through the same monitor.
func (statement *queryStatement) Exec(values []driver.Value) (driver.Result, error) {
	return statement.ExecContext(context.Background(), namedValues(values))
}

// ExecContext preserves native prepared statement execution when the driver supports it.
func (statement *queryStatement) ExecContext(ctx context.Context, values []driver.NamedValue) (driver.Result, error) {
	finish := statement.conn.completion(ctx, statement.sql, values)
	var result driver.Result
	var err error
	if executor, ok := statement.Stmt.(driver.StmtExecContext); ok {
		result, err = executor.ExecContext(ctx, values)
	} else if err = ctx.Err(); err == nil {
		result, err = statement.Stmt.Exec(positionalValues(values))
	}
	finish(err)
	return result, err
}

// Query delegates positional prepared reads through the same monitor.
func (statement *queryStatement) Query(values []driver.Value) (driver.Rows, error) {
	return statement.QueryContext(context.Background(), namedValues(values))
}

// QueryContext attaches a completion to the prepared result set exactly once.
func (statement *queryStatement) QueryContext(ctx context.Context, values []driver.NamedValue) (driver.Rows, error) {
	finish := statement.conn.completion(ctx, statement.sql, values)
	var rows driver.Rows
	var err error
	if executor, ok := statement.Stmt.(driver.StmtQueryContext); ok {
		rows, err = executor.QueryContext(ctx, values)
	} else if err = ctx.Err(); err == nil {
		rows, err = statement.Stmt.Query(positionalValues(values))
	}
	return observeRows(rows, err, finish)
}

// ColumnConverter preserves the driver's prepared statement parameter conversion.
func (statement *queryStatement) ColumnConverter(column int) driver.ValueConverter {
	if converter, ok := statement.Stmt.(driver.ColumnConverter); ok {
		return converter.ColumnConverter(column)
	}
	return driver.DefaultParameterConverter
}

// namedValues adapts legacy positional methods without losing argument order.
func namedValues(input []driver.Value) []driver.NamedValue {
	values := make([]driver.NamedValue, len(input))
	for index, value := range input {
		values[index] = driver.NamedValue{Ordinal: index + 1, Value: value}
	}
	return values
}

// positionalValues supplies ordered values for older driver statement interfaces.
func positionalValues(input []driver.NamedValue) []driver.Value {
	values := make([]driver.Value, len(input))
	for index, value := range input {
		values[index] = value.Value
	}
	return values
}

type queryRows struct {
	driver.Rows
	finish func(error)
	once   sync.Once
}

// observeRows immediately completes failed queries and otherwise tracks the result cursor.
func observeRows(rows driver.Rows, err error, finish func(error)) (driver.Rows, error) {
	if err != nil {
		finish(err)
		return rows, err
	}
	return &queryRows{Rows: rows, finish: finish}, nil
}

// Close records the caller's final cursor outcome or released early result.
func (rows *queryRows) Close() error {
	err := rows.Rows.Close()
	rows.once.Do(func() { rows.finish(err) })
	return err
}

// Next retains row errors after SQL execution, before an implicit cursor close.
func (rows *queryRows) Next(values []driver.Value) error {
	err := rows.Rows.Next(values)
	if err != nil && err != io.EOF {
		rows.once.Do(func() { rows.finish(err) })
	}
	return err
}

// HasNextResultSet preserves MariaDB's multi-result cursor contract.
func (rows *queryRows) HasNextResultSet() bool {
	result, ok := rows.Rows.(driver.RowsNextResultSet)
	return ok && result.HasNextResultSet()
}

// NextResultSet advances only when the underlying driver supports additional results.
func (rows *queryRows) NextResultSet() error {
	result, ok := rows.Rows.(driver.RowsNextResultSet)
	if !ok {
		return io.EOF
	}
	err := result.NextResultSet()
	if err != nil && err != io.EOF {
		rows.once.Do(func() { rows.finish(err) })
	}
	return err
}

// ColumnTypeScanType preserves driver-provided column scanning types.
func (rows *queryRows) ColumnTypeScanType(column int) reflect.Type {
	if types, ok := rows.Rows.(driver.RowsColumnTypeScanType); ok {
		return types.ColumnTypeScanType(column)
	}
	return reflect.TypeFor[any]()
}

// ColumnTypeDatabaseTypeName preserves native schema type names.
func (rows *queryRows) ColumnTypeDatabaseTypeName(column int) string {
	if types, ok := rows.Rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return types.ColumnTypeDatabaseTypeName(column)
	}
	return ""
}

// ColumnTypeNullable preserves supported nullability metadata.
func (rows *queryRows) ColumnTypeNullable(column int) (bool, bool) {
	if types, ok := rows.Rows.(driver.RowsColumnTypeNullable); ok {
		return types.ColumnTypeNullable(column)
	}
	return false, false
}

// ColumnTypePrecisionScale preserves supported decimal metadata.
func (rows *queryRows) ColumnTypePrecisionScale(column int) (int64, int64, bool) {
	if types, ok := rows.Rows.(driver.RowsColumnTypePrecisionScale); ok {
		return types.ColumnTypePrecisionScale(column)
	}
	return 0, 0, false
}

// ColumnTypeLength preserves supported width metadata.
func (rows *queryRows) ColumnTypeLength(column int) (int64, bool) {
	if types, ok := rows.Rows.(driver.RowsColumnTypeLength); ok {
		return types.ColumnTypeLength(column)
	}
	return 0, false
}
