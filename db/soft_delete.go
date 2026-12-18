package db

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type trashScope uint8

const (
	withoutTrashed trashScope = iota
	withTrashed
	onlyTrashed
)

var errNoTrash = errors.New("the model does not use soft deletion")

// WithTrashed includes both live and soft-deleted rows.
func (query Query) WithTrashed() Query { return query.withTrashScope(withTrashed) }

// OnlyTrashed restricts the query to soft-deleted rows.
func (query Query) OnlyTrashed() Query { return query.withTrashScope(onlyTrashed) }

// WithoutTrashed returns to the default live-row scope.
func (query Query) WithoutTrashed() Query { return query.withTrashScope(withoutTrashed) }

// withTrashScope validates the model and changes only the implicit lifecycle filter.
func (query Query) withTrashScope(scope trashScope) Query {
	if query.err == nil {
		if query.model.softDelete < 0 {
			query.err = errNoTrash
		} else {
			query.trash = scope
		}
	}
	return query
}

// trashCondition builds the model-owned null predicate without accepting caller input.
func (model *Model) trashCondition(scope trashScope) (condition, bool) {
	if model.softDelete < 0 || scope == withTrashed {
		return condition{}, false
	}
	column := model.fields[model.softDelete].Column
	if scope == onlyTrashed {
		return condition{sql: identifier(column) + " IS NOT NULL"}, true
	}
	return equalCondition(column, nil), true
}

// Trashed reports the loaded deletion state for a model with soft deletion.
func (record *Record) Trashed() (bool, error) {
	if record.model.softDelete < 0 {
		return false, errNoTrash
	}
	field := record.model.fields[record.model.softDelete].Name
	value, loaded := record.Value(field)
	if loaded {
		return value != nil, nil
	}
	if record.trash == withTrashed {
		return false, &FieldError{Field: field, Code: "notLoaded"}
	}
	return record.trash == onlyTrashed, nil
}

// Restore returns a trashed row to live queries using the original application predicates.
func (record *Record) Restore(ctx context.Context) error {
	return record.writeTrash(ctx, false)
}

// writeTrash changes one lifecycle state atomically and preserves unrelated pending field writes.
func (record *Record) writeTrash(ctx context.Context, deleted bool) error {
	if !record.Persisted() {
		return sql.ErrNoRows
	}
	writes, err := record.model.trashWrites(ctx, deleted)
	if err != nil {
		return err
	}
	from, to := onlyTrashed, withoutTrashed
	if deleted {
		from, to = withoutTrashed, onlyTrashed
	}
	where, args := record.identity(from)
	count, err := record.model.updateFields(ctx, record.conn, writes, where, args)
	if err != nil {
		return err
	}
	if count == 0 {
		return sql.ErrNoRows
	}
	record.accept(writes)
	record.trash = to
	return nil
}

// Delete deletes matching rows under the query's current application and lifecycle scopes.
func (query Query) Delete(ctx context.Context) (int64, error) {
	if query.err != nil {
		return 0, query.err
	}
	if query.model.softDelete >= 0 {
		return query.writeTrash(ctx, true)
	}
	return query.ForceDelete(ctx)
}

// ForceDelete physically deletes matching rows under both query scopes.
func (query Query) ForceDelete(ctx context.Context) (int64, error) {
	if err := query.bulkWriteError(); err != nil {
		return 0, err
	}
	where, args := query.predicates()
	return query.model.deleteRows(ctx, query.conn, where+query.orderAndLimit(), args)
}

// Restore clears the markers of matching trashed rows, keeping explicit predicates.
func (query Query) Restore(ctx context.Context) (int64, error) {
	return query.OnlyTrashed().writeTrash(ctx, false)
}

// writeTrash applies a bulk lifecycle write after staging the generated field values.
func (query Query) writeTrash(ctx context.Context, deleted bool) (int64, error) {
	if err := query.bulkWriteError(); err != nil {
		return 0, err
	}
	writes, err := query.model.trashWrites(ctx, deleted)
	if err != nil {
		return 0, err
	}
	where, args := query.predicates()
	return query.model.updateFields(ctx, query.conn, writes, where+query.orderAndLimit(), args)
}

// bulkWriteError rejects query errors and locks that belong to explicit SELECTs.
func (query Query) bulkWriteError() error {
	if query.err != nil {
		return query.err
	}
	if query.lock {
		return errors.New("a bulk write cannot carry a select lock")
	}
	if query.offset != 0 {
		return errors.New("a bulk write cannot carry an offset")
	}
	if len(query.vectors) > 0 {
		return errors.New("vector distance projections cannot be used for bulk writes")
	}
	return nil
}

// trashWrites encodes the deletion marker and automatic modification timestamps through the fields.
func (model *Model) trashWrites(ctx context.Context, deleted bool) ([]fieldWrite, error) {
	if model.softDelete < 0 {
		return nil, errNoTrash
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	var marker any
	if deleted {
		marker = now
	}
	write, err := model.generatedWrite(ctx, model.softDelete, marker)
	if err != nil {
		return nil, err
	}
	writes := []fieldWrite{write}
	for index, field := range model.fields {
		if field.timestamp.suppliesTime(false) {
			write, err := model.generatedWrite(ctx, index, now)
			if err != nil {
				return nil, err
			}
			writes = append(writes, write)
		}
	}
	return writes, nil
}
