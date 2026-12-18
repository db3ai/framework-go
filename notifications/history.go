package notifications

import (
	"context"
	"database/sql"
	"time"

	"github.com/db3ai/framework-go/db"
)

// writer is implemented by a connection pool and by a caller-owned transaction.
type writer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// recordDelivery stores the first history for an inbox item and channel. Direct deliveries have independent records.
func recordDelivery(ctx context.Context, target writer, entry Record) (string, error) {
	id, err := db.NewID()
	if err != nil {
		return "", err
	}
	var sent any
	if entry.Status == "sent" {
		sent = time.Now().UTC()
	}
	_, err = target.ExecContext(ctx, "INSERT INTO "+historyTable+`
		(id,user_id,type,occurrence_key,channel,address,content,status,in_app_id,reference,sent_at,created_at,updated_at)
		VALUES (?,?,?,NULLIF(?,''),?,?,?,?,NULLIF(?,''),NULLIF(?,''),?,UTC_TIMESTAMP(3),UTC_TIMESTAMP(3))
		ON DUPLICATE KEY UPDATE id=id`,
		id, entry.UserID, entry.Type, entry.Key, entry.Channel, entry.Address, []byte(entry.Content),
		entry.Status, entry.InAppID, entry.Reference, sent)
	return id, err
}

// History reads a bounded set of the trusted account's records for a notification type.
func (service *Service) History(ctx context.Context, userID, kind string, limit int) ([]Record, error) {
	if !db.ValidID(userID) || !typeName.MatchString(kind) || limit < 1 || limit > 100 {
		return nil, ErrInvalid
	}
	rows, err := service.pool.QueryContext(ctx, `SELECT id,user_id,type,COALESCE(occurrence_key,''),channel,
		address,content,status,COALESCE(in_app_id,''),COALESCE(reference,''),COALESCE(error,'') FROM `+
		historyTable+" WHERE user_id=? AND type=? ORDER BY id DESC LIMIT ?", userID, kind, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	records := make([]Record, 0)
	for rows.Next() {
		var entry Record
		var content []byte
		err := rows.Scan(&entry.ID, &entry.UserID, &entry.Type, &entry.Key, &entry.Channel, &entry.Address,
			&content, &entry.Status, &entry.InAppID, &entry.Reference, &entry.Error)
		if err != nil {
			return nil, err
		}
		entry.Content = content
		records = append(records, entry)
	}
	return records, rows.Err()
}

// Prune removes completed history before the application-owned retention deadline.
func (service *Service) Prune(ctx context.Context, before time.Time) (int64, error) {
	result, err := service.pool.ExecContext(ctx, "DELETE FROM "+historyTable+
		" WHERE created_at<? AND status IN ('sent','failed','skipped')", before.UTC())
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}
