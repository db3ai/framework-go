package db

import "errors"

// Comparison is a supported SQL operator for an application-supplied field value.
type Comparison string

const (
	Equal              Comparison = "="
	NotEqual           Comparison = "<>"
	LessThan           Comparison = "<"
	LessThanOrEqual    Comparison = "<="
	GreaterThan        Comparison = ">"
	GreaterThanOrEqual Comparison = ">="
	Like               Comparison = "LIKE"
	NotLike            Comparison = "NOT LIKE"
)

// WhereCompare adds a predicate using a registered field, a supported operator and a bound value.
// Equality and inequality against a converted null become SQL null checks.
func (query Query) WhereCompare(name string, comparison Comparison, value any) Query {
	if query.err != nil {
		return query
	}
	switch comparison {
	case Equal, NotEqual, LessThan, LessThanOrEqual, GreaterThan, GreaterThanOrEqual, Like, NotLike:
	default:
		query.err = errors.New("unsupported query comparison")
		return query
	}
	field, err := query.queryableField(name)
	if err != nil {
		query.err = err
		return query
	}
	binding, err := field.Filter(value)
	if err != nil {
		query.err = namedFieldError(name, err)
		return query
	}
	if comparison == Equal {
		return query.where(equalCondition(field.Column, binding))
	}
	if comparison == NotEqual {
		if binding == nil {
			return query.where(nullCondition(field.Column, true))
		}
		return query.where(condition{sql: identifier(field.Column) + "<>?", args: []any{binding}})
	}
	return query.where(condition{sql: identifier(field.Column) + " " + string(comparison) + " ?", args: []any{binding}})
}

// WhereBetween constrains a logical field to an inclusive interval.
func (query Query) WhereBetween(name string, lower, upper any) Query {
	return query.WhereCompare(name, GreaterThanOrEqual, lower).WhereCompare(name, LessThanOrEqual, upper)
}

// WhereNull selects rows where a registered field's stored column is null.
func (query Query) WhereNull(name string) Query {
	return query.whereNull(name, false)
}

// WhereNotNull selects rows where a registered field's stored column is present.
func (query Query) WhereNotNull(name string) Query {
	return query.whereNull(name, true)
}

// whereNull tests a registered column without treating SQL NULL as application input.
func (query Query) whereNull(name string, present bool) Query {
	if query.err != nil {
		return query
	}
	index, ok := query.model.index[name]
	if !ok {
		query.err = &FieldError{Field: name, Code: "unknown"}
		return query
	}
	return query.where(nullCondition(query.model.fields[index].Column, present))
}

// nullCondition builds the presence predicate for a model-owned column.
func nullCondition(column string, present bool) condition {
	suffix := " IS NULL"
	if present {
		suffix = " IS NOT NULL"
	}
	return condition{sql: identifier(column) + suffix}
}
