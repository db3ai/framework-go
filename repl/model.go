package repl

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/db3ai/framework-go/db"
)

// query uses the native model's logical filters, ordering and field serialization.
func (session Session) query(ctx context.Context, model *db.Model, message request) (any, error) {
	query := model.Query(session.Database)
	for _, filter := range message.Where {
		query = query.Where(filter.Field, filter.Value)
	}
	for _, order := range message.Order {
		switch strings.ToLower(order.Direction) {
		case "asc":
			query = query.OrderBy(order.Field, false)
		case "desc":
			query = query.OrderBy(order.Field, true)
		default:
			return nil, errors.New("sort direction must be asc or desc")
		}
	}
	if message.Limit != nil {
		query = query.Limit(*message.Limit)
	}
	switch message.Result {
	case "all":
		rows, err := query.All(ctx)
		if err != nil {
			return nil, err
		}
		if rows == nil {
			rows = []*db.Record{}
		}
		return rows, nil
	case "count":
		return query.Count(ctx)
	case "patch":
		return query.Patch(ctx, message.Values)
	case "first":
		row, err := query.First(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return row, err
	default:
		return nil, errors.New("query result must be all, count, first or patch")
	}
}

// save applies only changed logical fields to a new or freshly loaded record.
func (session Session) save(ctx context.Context, model *db.Model, message request) (*db.Record, error) {
	var row *db.Record
	var err error
	if message.Key == nil {
		row, err = model.New(session.Database)
	} else {
		row, err = model.Query(session.Database).Where(model.PrimaryKey(), message.Key).First(ctx)
	}
	if err != nil {
		return nil, err
	}
	for name, value := range message.Values {
		if err := row.Set(name, value); err != nil {
			return nil, err
		}
	}
	return row, row.Save(ctx)
}
