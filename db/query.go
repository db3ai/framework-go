package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

type condition struct {
	sql  string
	args []any
}

// Query is a reusable record query. Filters use logical names and bound SQL values.
type Query struct {
	model      *Model
	conn       Connection
	conditions []condition
	order      []string
	selection  []int
	vectors    []vectorProjection
	relations  []int
	limit      *int
	offset     uint64
	lock       bool
	trash      trashScope
	err        error
}

// Where adds an equality or null constraint through the bound field's SQL conversion.
func (query Query) Where(name string, value any) Query {
	return query.WhereCompare(name, Equal, value)
}

// WhereNot excludes a bound logical value, with nil translated to IS NOT NULL.
func (query Query) WhereNot(name string, value any) Query {
	return query.WhereCompare(name, NotEqual, value)
}

// WhereIn constrains a logical field to a set of values using its SQL conversion.
// An empty list matches no rows. Use Where with nil to match a SQL null.
func (query Query) WhereIn(name string, values ...any) Query {
	if query.err != nil {
		return query
	}
	spec, err := query.queryableField(name)
	if err != nil {
		query.err = err
		return query
	}
	args := make([]any, len(values))
	for index, value := range values {
		args[index], err = spec.Filter(value)
		if err != nil {
			query.err = namedFieldError(name, err)
			return query
		}
	}
	return query.where(inCondition(spec.Column, args))
}

// where appends a bound predicate without changing the reusable input query.
func (query Query) where(filter condition) Query {
	query.conditions = append(slices.Clone(query.conditions), filter)
	return query
}

// OrderBy orders the result by a queryable logical field.
func (query Query) OrderBy(name string, descending bool) Query {
	if query.err != nil {
		return query
	}
	spec, err := query.queryableField(name)
	if err != nil {
		query.err = err
		return query
	}
	direction := " ASC"
	if descending {
		direction = " DESC"
	}
	query.order = append(append([]string(nil), query.order...), identifier(spec.Column)+direction)
	return query
}

// Select loads selected fields and always retains the primary field for writes.
func (query Query) Select(names ...string) Query {
	if query.err != nil {
		return query
	}
	selected := make(map[int]bool, len(names)+1)
	selected[query.model.key] = true
	for _, name := range names {
		index, ok := query.model.index[name]
		if !ok {
			query.err = &FieldError{Field: name, Code: "unknown"}
			return query
		}
		selected[index] = true
	}
	query.selection = make([]int, 0, len(selected))
	for index := range query.model.fields {
		if selected[index] {
			query.selection = append(query.selection, index)
		}
	}
	return query
}

// Limit bounds the result rows, including explicit zero when a caller requests an empty page.
func (query Query) Limit(count int) Query {
	if query.err == nil && count < 0 {
		query.err = errors.New("query limit must be nonnegative")
	}
	query.limit = &count
	return query
}

// Offset skips the requested number of matching rows when reading a page.
func (query Query) Offset(count uint64) Query {
	query.offset = count
	return query
}

// ForUpdate locks selected rows on an explicitly supplied SQL transaction.
func (query Query) ForUpdate() Query {
	if query.err == nil {
		if _, inTransaction := query.conn.(*sql.Tx); !inTransaction {
			query.err = errors.New("row locks require an explicit transaction")
		}
	}
	query.lock = true
	return query
}

// All hydrates the query's selected fields through their own SQL definitions.
func (query Query) All(ctx context.Context) ([]*Record, error) {
	records, err := query.read(ctx)
	if err != nil {
		return nil, err
	}
	for _, relation := range query.relations {
		if err := query.loadRelation(ctx, relation, records); err != nil {
			return nil, err
		}
	}
	return records, nil
}

// read consumes and closes the result set before any included relation queries.
func (query Query) read(ctx context.Context) ([]*Record, error) {
	if query.err != nil {
		return nil, query.err
	}
	where, args := query.predicates()
	var statement strings.Builder
	statement.WriteString("SELECT ")
	selected := query.selected()
	for position, index := range selected {
		if position > 0 {
			statement.WriteByte(',')
		}
		statement.WriteString(identifier(query.model.fields[index].Column))
	}
	if len(query.vectors) > 0 {
		projectionArgs := make([]any, 0, len(query.vectors)+len(args))
		for _, vector := range query.vectors {
			statement.WriteString("," + vector.expression + " AS " + identifier(vector.alias))
			projectionArgs = append(projectionArgs, vector.vector)
		}
		args = append(projectionArgs, args...)
	}
	statement.WriteString(" FROM " + identifier(query.model.table) + where)
	statement.WriteString(query.orderAndLimit())
	if query.offset != 0 {
		if query.limit == nil {
			statement.WriteString(" LIMIT 18446744073709551615")
		}
		statement.WriteString(" OFFSET " + strconv.FormatUint(query.offset, 10))
	}
	if query.lock {
		statement.WriteString(" FOR UPDATE")
	}
	rows, err := query.conn.QueryContext(ctx, statement.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []*Record{}
	for rows.Next() {
		record, err := query.hydrate(ctx, rows, selected)
		if err != nil {
			return nil, err
		}
		result = append(result, record)
	}
	return result, rows.Err()
}

// First returns one record under the same scope, or sql.ErrNoRows.
func (query Query) First(ctx context.Context) (*Record, error) {
	if query.err != nil {
		return nil, query.err
	}
	if query.limit != nil && *query.limit == 0 {
		return nil, sql.ErrNoRows
	}
	records, err := query.Limit(1).All(ctx)
	if err != nil {
		return nil, err
	}
	if len(records) == 0 {
		return nil, sql.ErrNoRows
	}
	return records[0], nil
}

// Count returns the total under the same predicates, independently of projection and pagination.
func (query Query) Count(ctx context.Context) (int64, error) {
	return query.countColumn(ctx, "*")
}

// CountField counts non-null values of a logical field under the same query predicates.
func (query Query) CountField(ctx context.Context, name string) (int64, error) {
	if query.err != nil {
		return 0, query.err
	}
	index, ok := query.model.index[name]
	if !ok {
		return 0, &FieldError{Field: name, Code: "unknown"}
	}
	return query.countColumn(ctx, identifier(query.model.fields[index].Column))
}

// countColumn aggregates the filtered relation before projection and paging.
func (query Query) countColumn(ctx context.Context, target string) (int64, error) {
	if query.err != nil {
		return 0, query.err
	}
	if query.lock {
		return 0, errors.New("a count cannot carry a row lock")
	}
	where, args := query.predicates()
	var count int64
	err := query.conn.QueryRowContext(ctx, "SELECT COUNT("+target+") FROM "+identifier(query.model.table)+where, args...).Scan(&count)
	return count, err
}

// hydrate directs each returned SQL column into its per-record owner.
func (query Query) hydrate(ctx context.Context, row *sql.Rows, selected []int) (*Record, error) {
	record := query.model.bind(query.conn)
	targets := make([]any, len(selected)+len(query.vectors))
	for position, index := range selected {
		targets[position] = record.bindField(index).bound
	}
	distances := make([]sql.NullFloat64, len(query.vectors))
	for index := range distances {
		targets[len(selected)+index] = &distances[index]
	}
	if err := row.Scan(targets...); err != nil {
		return nil, err
	}
	for _, index := range selected {
		record.fields[index].loaded = true
	}
	if len(distances) > 0 {
		record.distances = make(map[string]float64, len(distances))
		for index, distance := range distances {
			if distance.Valid {
				record.distances[query.vectors[index].alias] = distance.Float64
			}
		}
	}
	key, err := record.fields[query.model.key].bound.Prepare(ctx)
	if err != nil {
		return nil, err
	}
	if key == nil {
		return nil, errors.New("a loaded record is missing its primary value")
	}
	record.key = key
	record.persisted = true
	record.scope = query.conditions
	record.trash = query.trash
	return record, nil
}

// selected enumerates returned fields in definition order.
func (query Query) selected() []int {
	selected := make([]int, 0, len(query.model.fields))
	for index := range query.model.fields {
		field := query.model.fields[index]
		ordinary := query.selection == nil && !field.explicitSelection
		if ordinary || index == query.model.softDelete ||
			slices.Contains(query.selection, index) || slices.Contains(query.relations, index) {
			selected = append(selected, index)
		}
	}
	return selected
}

// orderAndLimit applies the caller's row ordering and bound to reads and bulk writes.
func (query Query) orderAndLimit() string {
	var suffix string
	if len(query.order) > 0 {
		suffix = " ORDER BY " + strings.Join(query.order, ",")
	}
	if query.limit != nil {
		suffix += " LIMIT " + strconv.Itoa(*query.limit)
	}
	return suffix
}

// predicates combines application conditions with the model's lifecycle filter.
func (query Query) predicates() (string, []any) {
	conditions := query.conditions
	if filter, ok := query.model.trashCondition(query.trash); ok {
		conditions = append(slices.Clone(conditions), filter)
	}
	return predicateSQL(conditions)
}

// queryableField prevents filters or sorting on hidden credential storage.
func (query Query) queryableField(name string) (Field, error) {
	index, ok := query.model.index[name]
	if !ok || query.model.fields[index].Filter == nil {
		return Field{}, fmt.Errorf("field %q is not queryable", name)
	}
	return query.model.fields[index], nil
}

// equalCondition binds one owned column, treating null as a SQL null check.
func equalCondition(column string, value any) condition {
	if value == nil {
		return condition{sql: identifier(column) + " IS NULL"}
	}
	return condition{sql: identifier(column) + "=?", args: []any{value}}
}

// inCondition binds one value per placeholder on an already validated column.
func inCondition(column string, args []any) condition {
	if len(args) == 0 {
		return condition{sql: "FALSE"}
	}
	return condition{sql: identifier(column) + " IN (?" + strings.Repeat(",?", len(args)-1) + ")", args: args}
}

// predicateSQL uses only registered identifiers and the corresponding bound values.
func predicateSQL(conditions []condition) (string, []any) {
	if len(conditions) == 0 {
		return "", nil
	}
	clauses := make([]string, 0, len(conditions))
	args := make([]any, 0, len(conditions))
	for _, filter := range conditions {
		clauses = append(clauses, filter.sql)
		args = append(args, filter.args...)
	}
	return " WHERE " + strings.Join(clauses, " AND "), args
}
