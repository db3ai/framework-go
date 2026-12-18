package inapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const scopeFilter = "user_id=? AND scope_type=? AND scope_id=?"
const isoDate = "'%Y-%m-%dT%H:%i:%s.%fZ'"

// Inbox returns the authenticated recipient's scoped page and global unread count without changing state.
func (service *Service) Inbox(ctx context.Context, userID string, query InboxQuery) (Page, error) {
	if query.Limit == 0 {
		query.Limit = 25
	}
	if query.Limit < 1 || query.Limit > 100 || query.Before != "" && !position.MatchString(query.Before) {
		return Page{}, ErrInvalid
	}
	sqlQuery := "SELECT id,type,subject,message," + isoColumn("created_at") + "," + isoColumn("read_at") + "," + isoColumn("dismissed_at") + "," + isoColumn("archived_at") +
		" FROM " + table + " WHERE " + scopeFilter + " AND archived_at IS NULL"
	switch query.View {
	case "", "inbox":
	case "banners":
		sqlQuery += " AND presentation='banner' AND dismissed_at IS NULL"
	case "unread":
		sqlQuery += " AND read_at IS NULL"
	default:
		return Page{}, ErrInvalid
	}
	if err := service.reader(ctx, userID, query.Scope, "read"); err != nil {
		return Page{}, err
	}
	args := []any{userID, query.Scope.Type, query.Scope.storedID()}
	if query.Before != "" {
		sqlQuery += " AND id<?"
		args = append(args, query.Before)
	}
	rows, err := service.pool.QueryContext(ctx, sqlQuery+" ORDER BY id DESC LIMIT ?", append(args, query.Limit+1)...)
	if err != nil {
		return Page{}, err
	}
	defer rows.Close()
	page := Page{Items: make([]Item, 0, query.Limit)}
	for rows.Next() {
		if len(page.Items) == query.Limit {
			last := page.Items[len(page.Items)-1].ID
			page.NextBefore = &last
			break
		}
		var item Item
		var content []byte
		if err := rows.Scan(&item.ID, &item.Type, &item.Subject, &content, &item.CreatedAt, &item.ReadAt, &item.DismissedAt, &item.ArchivedAt); err != nil {
			return Page{}, err
		}
		if err := json.Unmarshal(content, &item.Message); err != nil {
			return Page{}, err
		}
		page.Items = append(page.Items, item)
	}
	if err := rows.Err(); err != nil {
		return Page{}, err
	}
	if err := rows.Close(); err != nil {
		return Page{}, err
	}
	err = service.pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE "+scopeFilter+" AND archived_at IS NULL AND read_at IS NULL",
		userID, query.Scope.Type, query.Scope.storedID()).Scan(&page.UnreadCount)
	return page, err
}

// isoColumn projects a UTC DATETIME at the exact wire precision used by every Notes edition.
func isoColumn(column string) string {
	return "CONCAT(LEFT(DATE_FORMAT(" + column + "," + isoDate + "),23),'Z')"
}

// Update performs one independent state transition on a currently authorized recipient item.
func (service *Service) Update(ctx context.Context, userID, id, transition string, scope Scope) error {
	if !position.MatchString(id) {
		return ErrInvalid
	}
	var update string
	switch transition {
	case "read":
		update = "read_at=UTC_TIMESTAMP(3) WHERE read_at IS NULL"
	case "unread":
		update = "read_at=NULL WHERE read_at IS NOT NULL"
	case "dismiss":
		update = "dismissed_at=UTC_TIMESTAMP(3) WHERE dismissed_at IS NULL"
	case "archive":
		update = "archived_at=UTC_TIMESTAMP(3) WHERE archived_at IS NULL"
	default:
		return ErrInvalid
	}
	if err := service.reader(ctx, userID, scope, "update"); err != nil {
		return err
	}
	result, err := service.pool.ExecContext(ctx, "UPDATE "+table+" SET "+update+" AND id=? AND "+scopeFilter,
		id, userID, scope.Type, scope.storedID())
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 0 {
		service.changed(ctx, userID)
		return nil
	}
	// Equal state is a successful retry. Unknown and foreign IDs share the same error.
	err = service.pool.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE id=? AND "+scopeFilter,
		id, userID, scope.Type, scope.storedID()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

// ReadSubject marks the recipient's unread items about one subject, including archived rows.
func (service *Service) ReadSubject(ctx context.Context, userID string, scope Scope, subject string) (int64, error) {
	if !identifier(subject) {
		return 0, ErrInvalid
	}
	return service.markRead(ctx, userID, scope, "subject=?", subject)
}

// ReadAll marks every unread, unarchived item in the recipient's explicit scope.
func (service *Service) ReadAll(ctx context.Context, userID string, scope Scope) (int64, error) {
	return service.markRead(ctx, userID, scope, "archived_at IS NULL")
}

// markRead applies one scoped write and signals only an actual post-commit state change.
func (service *Service) markRead(ctx context.Context, userID string, scope Scope, filter string, filterArgs ...any) (int64, error) {
	if err := service.reader(ctx, userID, scope, "update"); err != nil {
		return 0, err
	}
	args := append([]any{userID, scope.Type, scope.storedID()}, filterArgs...)
	result, err := service.pool.ExecContext(ctx, "UPDATE "+table+" SET read_at=UTC_TIMESTAMP(3) WHERE "+scopeFilter+" AND read_at IS NULL AND "+filter, args...)
	if err != nil {
		return 0, err
	}
	changed, err := result.RowsAffected()
	if err == nil && changed != 0 {
		service.changed(ctx, userID)
	}
	return changed, err
}

// IsUnread checks a receipt for trusted server work such as a scheduled notification follow-up.
func (service *Service) IsUnread(ctx context.Context, id string) (bool, error) {
	if !position.MatchString(id) {
		return false, nil
	}
	var unread bool
	err := service.pool.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+table+" WHERE id=? AND read_at IS NULL AND archived_at IS NULL)", id).Scan(&unread)
	return unread, err
}
