package serialization

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/db3ai/framework-go/db"
)

const maxConcurrentLookups = 8

// recordSlot identifies the result shared by every occurrence of a validated reference.
type recordSlot int

// recordIdentity keeps string and integer primary keys distinct within each model.
type recordIdentity struct {
	name string
	id   any
}

// recordLookup retains the canonical model and the first occurrence's diagnostic path.
type recordLookup struct {
	model *db.Model
	id    any
	path  string
}

// recordLookups collects distinct requests while validation walks the envelope.
type recordLookups struct {
	slots    map[recordIdentity]recordSlot
	requests []recordLookup
}

// add reuses an existing slot for the same registered model and typed primary key.
func (plan *recordLookups) add(name string, model *db.Model, id any, path string) recordSlot {
	identity := recordIdentity{name: name, id: id}
	if slot, exists := plan.slots[identity]; exists {
		return slot
	}
	if plan.slots == nil {
		plan.slots = make(map[recordIdentity]recordSlot)
	}
	slot := recordSlot(len(plan.requests))
	plan.slots[identity] = slot
	plan.requests = append(plan.requests, recordLookup{model: model, id: id, path: path})
	return slot
}

// read resolves the complete plan with bounded SQL concurrency on a pool.
// Dedicated connections keep serial reads and use the caller's original scope.
func (plan *recordLookups) read(ctx context.Context, conn db.Connection) ([]*db.Record, error) {
	if len(plan.requests) == 0 {
		return nil, nil
	}
	workers := 1
	if _, pooled := conn.(*sql.DB); pooled {
		workers = min(len(plan.requests), maxConcurrentLookups)
	}
	selected := make([]*db.Record, len(plan.requests))
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var index atomic.Int64
	var pending sync.WaitGroup
	// Claim the next distinct lookup until the plan finishes or a read fails.
	lookup := func() {
		for ctx.Err() == nil {
			position := int(index.Add(1) - 1)
			if position >= len(plan.requests) {
				return
			}
			record, err := plan.requests[position].read(ctx, conn)
			if err != nil {
				cancel(err)
				return
			}
			selected[position] = record
		}
	}
	for range workers - 1 {
		pending.Go(lookup)
	}
	lookup()
	pending.Wait()
	if cause := context.Cause(ctx); cause != nil {
		var failure *Error
		if errors.As(cause, &failure) {
			return nil, failure
		}
		return nil, newError("deserialize", "active_record_restore_failed", plan.requests[0].path, cause)
	}
	return selected, nil
}

// read reloads a current record through its model's usual visibility rules.
func (lookup recordLookup) read(ctx context.Context, conn db.Connection) (*db.Record, error) {
	record, err := lookup.model.Query(conn).Where(lookup.model.PrimaryKey(), lookup.id).First(ctx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, newError("deserialize", "active_record_not_found", lookup.path, err)
	}
	if err != nil {
		return nil, newError("deserialize", "active_record_restore_failed", lookup.path, err)
	}
	return record, nil
}

// restoreRecords fills validated slots after all reads have completed successfully.
func restoreRecords(state any, selected []*db.Record) any {
	switch value := state.(type) {
	case recordSlot:
		return selected[value]
	case []any:
		for index, item := range value {
			value[index] = restoreRecords(item, selected)
		}
	case map[string]any:
		for key, item := range value {
			value[key] = restoreRecords(item, selected)
		}
	}
	return state
}
