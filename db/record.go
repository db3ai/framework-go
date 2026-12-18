package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// ErrGeneratedIdentity reports an acknowledged insert whose generated key could not be recovered.
var ErrGeneratedIdentity = errors.New("the database acknowledged the insert without a usable generated key")

type recordField struct {
	bound  BoundField
	loaded bool
	dirty  bool
}

// Record is one model instance bound to an explicit connection and query scope.
// Instances belong to one caller and should be reloaded outside a completed transaction.
type Record struct {
	model     *Model
	conn      Connection
	fields    []recordField
	distances map[string]float64
	scope     []condition
	trash     trashScope
	key       driver.Value
	persisted bool
	removed   bool
}

// Set assigns a trusted logical field. The primary key becomes immutable on save.
func (record *Record) Set(name string, input any) error {
	index, ok := record.model.index[name]
	if !ok {
		return &FieldError{Field: name, Code: "unknown"}
	}
	if record.removed || (record.persisted && index == record.model.key) || index == record.model.softDelete ||
		!record.model.fields[index].acceptsTimestampInput() {
		return &FieldError{Field: name, Code: "readOnly"}
	}
	return record.set(index, input)
}

// Fill applies only the model's request allowlist. The caller handles validation
// errors before attempting to persist the record.
func (record *Record) Fill(values map[string]any) error {
	for index, spec := range record.model.fields {
		if input, present := values[spec.Name]; present && record.model.fillable[index] {
			if err := record.Set(spec.Name, input); err != nil {
				return err
			}
		}
	}
	return nil
}

// set marks a field dirty only after it accepts the value.
func (record *Record) set(index int, input any) error {
	value := record.bindField(index)
	if err := value.bound.Set(input); err != nil {
		return namedFieldError(record.model.fields[index].Name, err)
	}
	value.loaded = true
	value.dirty = true
	if password, ok := value.bound.(*passwordValue); ok {
		value.dirty = password.needsWrite()
	}
	return nil
}

// bindField allocates one private instance when a value is loaded, assigned, or inserted.
func (record *Record) bindField(index int) *recordField {
	value := &record.fields[index]
	if value.bound == nil {
		value.bound = record.model.fields[index].Bind()
	}
	return value
}

// Value exposes the field's public value and distinguishes an omitted field from a loaded null.
func (record *Record) Value(name string) (any, bool) {
	index, ok := record.model.index[name]
	if !ok || !record.fields[index].loaded {
		return nil, false
	}
	return record.fields[index].bound.Display()
}

// Project builds a display projection from the loaded fields.
func (record *Record) Project() map[string]any {
	result := make(map[string]any, len(record.fields))
	for index, spec := range record.model.fields {
		if spec.omitProjection || !record.fields[index].loaded {
			continue
		}
		if value, visible := record.fields[index].bound.Display(); visible {
			result[spec.Name] = value
		}
	}
	return result
}

// MarshalJSON uses only field-owned projections. Private SQL values never appear.
func (record *Record) MarshalJSON() ([]byte, error) { return json.Marshal(record.Project()) }

// VerifyPassword checks the credential in the record's persisted connection view.
func (record *Record) VerifyPassword(ctx context.Context, name, plaintext string) (bool, error) {
	index, ok := record.model.index[name]
	if !ok || !record.fields[index].loaded || !record.Persisted() {
		return false, nil
	}
	value, ok := record.fields[index].bound.(*passwordValue)
	if !ok {
		return false, &FieldError{Field: name, Code: "password"}
	}
	return value.field.Verify(ctx, plaintext)
}

type fieldWrite struct {
	index int
	bound BoundField
	value driver.Value
}

// Validate checks every field on insert and loaded or assigned fields on update.
// It returns all field errors without issuing SQL or preparing sensitive writes.
func (record *Record) Validate() error {
	return record.validate(nil)
}

// validate reports assignment and validation failures in model field order.
func (record *Record) validate(assignments map[int]error) error {
	var failures []error
	for index, spec := range record.model.fields {
		if err := assignments[index]; err != nil {
			failures = append(failures, err)
			continue
		}
		current := record.fields[index]
		if (record.persisted && !current.loaded) || spec.timestamp.suppliesTime(!record.persisted) ||
			record.omitsDatabaseDefault(index) {
			continue
		}
		if validator, ok := record.bindField(index).bound.(FieldValidator); ok {
			if err := validator.Validate(); err != nil {
				failures = append(failures, namedFieldError(spec.Name, err))
			}
		}
	}
	return joinFieldErrors(failures)
}

// Save inserts a record or updates only dirty fields and automatic timestamps.
// Field state advances after SQL acknowledges the write on this record's connection.
func (record *Record) Save(ctx context.Context) error {
	if record.conn == nil {
		return errors.New("records require an SQL connection")
	}
	if record.removed {
		return sql.ErrNoRows
	}
	if record.persisted && record.key == nil {
		return ErrGeneratedIdentity
	}
	if err := record.Validate(); err != nil {
		return err
	}
	if record.persisted && !record.Dirty() && !slices.ContainsFunc(record.model.fields, func(field Field) bool {
		return field.allowTimestampInput && field.timestamp.suppliesTime(false)
	}) {
		return nil
	}
	writes, err := record.prepare(ctx)
	if err != nil || (record.persisted && len(writes) == 0) {
		return err
	}
	if record.persisted {
		err = record.update(ctx, writes)
	} else {
		writes, err = record.insert(ctx, writes)
	}
	if err != nil {
		return err
	}
	record.accept(writes)
	record.persisted = true
	return nil
}

// accept adopts only the field states included in a successful SQL write.
func (record *Record) accept(writes []fieldWrite) {
	for _, write := range writes {
		write.bound.Saved()
		record.fields[write.index] = recordField{bound: write.bound, loaded: true}
	}
}

// prepare stages generated values separately so a rejected write does not change their display.
func (record *Record) prepare(ctx context.Context) ([]fieldWrite, error) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	writes := make([]fieldWrite, 0, len(record.fields))
	for index, spec := range record.model.fields {
		current := record.fields[index]
		generate := spec.timestamp.suppliesTime(!record.persisted)
		if record.persisted && !current.dirty && !generate {
			continue
		}
		if record.omitsDatabaseDefault(index) {
			continue
		}
		if generate {
			write, err := record.model.generatedWrite(ctx, index, now)
			if err != nil {
				return nil, err
			}
			writes = append(writes, write)
			continue
		}
		bound := record.bindField(index).bound
		value, err := bound.Prepare(ctx)
		if err != nil {
			return nil, namedFieldError(spec.Name, err)
		}
		if index == record.model.key && value == nil {
			if spec.Storage.AutoIncrement {
				continue
			}
			return nil, &FieldError{Field: spec.Name, Code: "required"}
		}
		writes = append(writes, fieldWrite{index: index, bound: bound, value: value})
	}
	return writes, nil
}

// omitsDatabaseDefault reports whether an insert leaves a generated column to SQL.
func (record *Record) omitsDatabaseDefault(index int) bool {
	if record.persisted {
		return false
	}
	spec, state := record.model.fields[index], record.fields[index]
	if spec.Storage.AutoIncrement {
		return !state.loaded
	}
	if spec.databaseULID {
		if state.bound == nil {
			return true
		}
		text, compatible := state.bound.(*boundText)
		return compatible && (text.text == nil || *text.text == "")
	}
	return false
}

// generatedWrite prepares a model-owned value in temporary field state.
func (model *Model) generatedWrite(ctx context.Context, index int, input any) (fieldWrite, error) {
	spec := model.fields[index]
	bound := spec.Bind()
	if err := bound.Set(input); err != nil {
		return fieldWrite{}, namedFieldError(spec.Name, err)
	}
	value, err := bound.Prepare(ctx)
	return fieldWrite{index: index, bound: bound, value: value}, namedFieldError(spec.Name, err)
}

// insert adopts a supplied or generated key from this statement's own acknowledgement.
func (record *Record) insert(ctx context.Context, writes []fieldWrite) ([]fieldWrite, error) {
	columns := make([]string, len(writes))
	parameters := make([]string, len(writes))
	args := make([]any, len(writes))
	var key driver.Value
	keyWrite := -1
	for index, write := range writes {
		columns[index] = identifier(record.model.fields[write.index].Column)
		parameters[index] = record.model.fields[write.index].parameter()
		args[index] = write.value
		if write.index == record.model.key {
			key = write.value
			keyWrite = index
		}
	}
	statement := "INSERT INTO " + identifier(record.model.table) + " (" + strings.Join(columns, ",") +
		") VALUES (" + strings.Join(parameters, ",") + ")"
	primary := record.model.fields[record.model.key]
	autoKey := primary.Storage.AutoIncrement && (key == nil || key == uint64(0) || key == int64(0))
	var returning []int
	for index, spec := range record.model.fields {
		if spec.databaseULID && !slices.ContainsFunc(writes, func(write fieldWrite) bool { return write.index == index }) {
			returning = append(returning, index)
		}
	}
	if len(returning) > 0 {
		if autoKey && !slices.Contains(returning, record.model.key) {
			returning = append(returning, record.model.key)
		}
		return record.insertReturning(ctx, statement, args, writes, returning, key)
	}
	result, err := record.conn.ExecContext(ctx, statement, args...)
	if err != nil {
		return nil, err
	}
	// An acknowledged insert must never be issued again if identity hydration fails.
	record.persisted = true
	if autoKey {
		id, err := result.LastInsertId()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrGeneratedIdentity, err)
		}
		if id == 0 && key == nil {
			return nil, ErrGeneratedIdentity
		}
		if id != 0 {
			// MySQL's driver retains the unsigned protocol bits in the signed Result API.
			write, err := record.model.generatedWrite(ctx, record.model.key, uint64(id))
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrGeneratedIdentity, err)
			}
			key = write.value
			if keyWrite < 0 {
				writes = append(writes, write)
			} else {
				writes[keyWrite] = write
			}
		}
	}
	record.key = key
	return writes, nil
}

// insertReturning retrieves generated values from this MariaDB statement on the record's connection.
func (record *Record) insertReturning(ctx context.Context, statement string, args []any, writes []fieldWrite, returning []int, key driver.Value) ([]fieldWrite, error) {
	columns := make([]string, len(returning))
	targets := make([]any, len(returning))
	generated := make([]fieldWrite, len(returning))
	for position, index := range returning {
		field := record.model.fields[index]
		columns[position] = identifier(field.Column)
		generated[position] = fieldWrite{index: index, bound: field.Bind()}
		targets[position] = generated[position].bound
	}
	rows, err := record.conn.QueryContext(ctx, statement+" RETURNING "+strings.Join(columns, ","), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, err
		}
		record.persisted = true
		return nil, ErrGeneratedIdentity
	}
	// Acknowledged writes cannot be retried if generated values cannot be bound.
	record.persisted = true
	if err := rows.Scan(targets...); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrGeneratedIdentity, err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrGeneratedIdentity, err)
	}
	for position := range generated {
		write := &generated[position]
		value, err := write.bound.Prepare(ctx)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrGeneratedIdentity, err)
		}
		if write.index == record.model.key {
			key = value
			if key == nil {
				return nil, ErrGeneratedIdentity
			}
		}
		write.value = value
	}
	record.key = key
	return append(writes, generated...), nil
}

// update keeps the predicates that established this record's original scope.
func (record *Record) update(ctx context.Context, writes []fieldWrite) error {
	where, args := record.identity(record.trash)
	count, err := record.model.updateFields(ctx, record.conn, writes, where, args)
	if err != nil || count > 0 {
		return err
	}
	// MariaDB can report zero changed rows when a matching assignment writes identical values.
	var exists int
	return record.conn.QueryRowContext(ctx, "SELECT 1 FROM "+identifier(record.model.table)+where+" LIMIT 1", args...).Scan(&exists)
}

// updateFields writes only the already prepared values and returns database acknowledgement.
func (model *Model) updateFields(ctx context.Context, conn Connection, writes []fieldWrite, suffix string, scopeArgs []any) (int64, error) {
	assignments := make([]string, len(writes))
	args := make([]any, 0, len(writes)+1)
	for index, write := range writes {
		field := model.fields[write.index]
		assignments[index] = identifier(field.Column) + "=" + field.parameter()
		args = append(args, write.value)
	}
	table := identifier(model.table)
	result, err := conn.ExecContext(ctx, "UPDATE "+table+" SET "+strings.Join(assignments, ",")+suffix, append(args, scopeArgs...)...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// Delete soft deletes opted-in records and physically deletes other records.
func (record *Record) Delete(ctx context.Context) error {
	if record.model.softDelete >= 0 {
		return record.writeTrash(ctx, true)
	}
	return record.ForceDelete(ctx)
}

// ForceDelete physically removes the row while retaining the original application predicates.
func (record *Record) ForceDelete(ctx context.Context) error {
	if !record.Persisted() {
		return sql.ErrNoRows
	}
	where, args := record.identity(withTrashed)
	count, err := record.model.deleteRows(ctx, record.conn, where, args)
	if err != nil {
		return err
	}
	if count == 0 {
		return sql.ErrNoRows
	}
	record.removed = true
	return nil
}

// deleteRows removes the rows allowed by the supplied conditions.
func (model *Model) deleteRows(ctx context.Context, conn Connection, suffix string, args []any) (int64, error) {
	result, err := conn.ExecContext(ctx, "DELETE FROM "+identifier(model.table)+suffix, args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// identity combines the original key, the caller's predicates and the required lifecycle state.
func (record *Record) identity(trash trashScope) (string, []any) {
	primary := record.model.fields[record.model.key]
	conditions := append([]condition{equalCondition(primary.Column, record.key)}, record.scope...)
	if filter, ok := record.model.trashCondition(trash); ok {
		conditions = append(conditions, filter)
	}
	return predicateSQL(conditions)
}
