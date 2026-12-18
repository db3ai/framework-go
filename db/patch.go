package db

import "context"

// Patch updates matching rows through the model's field codecs in one SQL statement.
// It honors the query filters, trash scope and row limit on the supplied connection.
// Assignments are trusted app values. Unknown keys are ignored.
func (query Query) Patch(ctx context.Context, values map[string]any) (int64, error) {
	if err := query.bulkWriteError(); err != nil {
		return 0, err
	}
	record := query.model.bind(query.conn)
	record.persisted = true
	assignments := make(map[int]error)
	for index, field := range query.model.fields {
		if value, provided := values[field.Name]; provided {
			if err := record.set(index, value); err != nil {
				assignments[index] = err
			}
		}
	}
	if err := record.validate(assignments); err != nil {
		return 0, err
	}
	writes, err := record.prepare(ctx)
	if err != nil || len(writes) == 0 {
		return 0, err
	}
	where, args := query.predicates()
	return query.model.updateFields(ctx, query.conn, writes, where+query.orderAndLimit(), args)
}
