package queue

import (
	"context"
	"database/sql"
	"errors"

	"github.com/db3ai/framework-go/db"
)

// Cancel removes one waiting delivery using an authorized receipt. An empty lane
// lets a trusted operator search the whole queue. The saved run keeps its history.
func (queue *Queue) Cancel(ctx context.Context, lane, id string) (bool, error) {
	transaction, err := queue.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer transaction.Rollback()
	cancelled, err := CancelWaitingDelivery(ctx, transaction, lane, id)
	if err != nil {
		return false, err
	}
	if err := transaction.Commit(); err != nil {
		return false, err
	}
	return cancelled, nil
}

// CancelWaitingDelivery locks and removes a waiting delivery using the caller's
// transaction. A producer retiring an occurrence can commit both removals and
// the saved run's cancellation together.
func CancelWaitingDelivery(ctx context.Context, transaction *sql.Tx, lane, id string) (bool, error) {
	var kind string
	var run sql.NullString
	err := transaction.QueryRowContext(ctx, `SELECT job_name,recorded_run_id FROM db3_go_jobs
		WHERE id=? AND (?='' OR queue_name=?) AND state='queued' AND lease_token IS NULL FOR UPDATE`, id, lane, lane).Scan(&kind, &run)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if run.Valid {
		if err := cancelSavedRun(ctx, transaction, kind, runDelivery{RunID: run.String, DeliveryKey: id}); err != nil {
			return false, err
		}
	}
	_, err = transaction.ExecContext(ctx, "DELETE FROM db3_go_jobs WHERE id=?", id)
	return err == nil, err
}

// CancelBrokerJobRun settles the exact retained generation in a durable broker cancellation receipt.
// The caller authorizes the Redis receipt before submitting its reference.
func (queue *Queue) CancelBrokerJobRun(ctx context.Context, kind, id, generation string) error {
	if kind == "" || len(kind) > 200 || !db.ValidID(id) || len(generation) != 26 && len(generation) != 36 {
		return ErrJobRunNotFound
	}
	return cancelSavedRun(ctx, queue.pool, kind, runDelivery{RunID: id, DeliveryKey: generation})
}

// cancelSavedRun updates only the generation owned by the retired delivery.
func cancelSavedRun(ctx context.Context, target executor, kind string, reference runDelivery) error {
	_, err := target.ExecContext(ctx, `UPDATE job_runs
		SET status='cancelled',error='Cancelled by the operator.',cancel_requested_at=COALESCE(cancel_requested_at,UTC_TIMESTAMP(3)),
			completed_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3)
		WHERE id=? AND BINARY job_type=? AND BINARY delivery_key=? AND status='waiting' AND lease_token IS NULL`,
		reference.RunID, kind, reference.DeliveryKey)
	return err
}
