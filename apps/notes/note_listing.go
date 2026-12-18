package notes

import (
	"context"
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/db3ai/framework-go/db"
)

const notePageLimit = 100
const maxNoteOffset = 1<<53 - 1

var errNoteListFilters = errors.New("invalid Notes list filters")

type noteListOptions struct {
	limit        int
	offset       uint64
	from, before *time.Time
	filtered     bool
}

type notePage struct {
	Notes []Note `json:"notes"`
	Total *int64 `json:"total,omitempty"`
}

// parseNoteList validates optional paging and calendar-day filters before querying.
func parseNoteList(raw string) (noteListOptions, error) {
	page := noteListOptions{limit: notePageLimit}
	query, err := url.ParseQuery(raw)
	if err != nil {
		return page, errNoteListFilters
	}
	for _, name := range []string{"limit", "offset", "from", "before"} {
		values, present := query[name]
		if !present {
			continue
		}
		if len(values) != 1 {
			return page, errNoteListFilters
		}
		page.filtered = true
		if err := page.apply(name, values[0]); err != nil {
			return page, err
		}
	}
	return page, nil
}

// apply records a single validated list option.
func (page *noteListOptions) apply(name, value string) error {
	switch name {
	case "limit", "offset":
		count, err := strconv.ParseUint(value, 10, 64)
		if err != nil || count > maxNoteOffset || (name == "limit" && count > notePageLimit) {
			return errNoteListFilters
		}
		if name == "limit" {
			page.limit = int(count)
		} else {
			page.offset = count
		}
	case "from", "before":
		day, err := time.Parse(time.DateOnly, value)
		if err != nil || day.Format(time.DateOnly) != value {
			return errNoteListFilters
		}
		if name == "from" {
			page.from = &day
		} else {
			page.before = &day
		}
	}
	return nil
}

// listPage reads one owner-scoped window and its filtered count when options were supplied.
func (store *Store) listPage(ctx context.Context, owner string, page noteListOptions) (notePage, error) {
	query := store.owned(owner)
	if page.from != nil {
		query = query.WhereCompare("createdAt", db.GreaterThanOrEqual, *page.from)
	}
	if page.before != nil {
		query = query.WhereCompare("createdAt", db.LessThan, *page.before)
	}
	query = query.OrderBy("createdAt", true).OrderBy("id", true).Limit(page.limit).Offset(page.offset)

	var result notePage
	if page.filtered {
		total, err := query.Count(ctx)
		if err != nil {
			return result, err
		}
		result.Total = &total
	}
	records, err := query.All(ctx)
	if err != nil {
		return result, err
	}
	result.Notes = make([]Note, 0, len(records))
	for _, record := range records {
		note, err := projectNote(record)
		if err != nil {
			return notePage{}, err
		}
		result.Notes = append(result.Notes, note)
	}
	return result, nil
}
