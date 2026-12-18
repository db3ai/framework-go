package queue

import (
	"context"
	"encoding/json"
	"errors"
)

// RetainReceipt keeps selected delivery metadata and its terminal outcome
// independently of queue storage. Enroll on the same transaction as dispatch.
func (transaction *Transaction) RetainReceipt(ctx context.Context, jobID string, metadata json.RawMessage) error {
	if !json.Valid(metadata) {
		return errors.New("queue receipt metadata must be JSON")
	}
	_, err := transaction.tx.ExecContext(ctx, `INSERT INTO db3_go_queue_receipts
		(job_id,queue_name,job_name,version,metadata,status,attempts,last_error)
		SELECT id,queue_name,job_name,version,?,IF(state IN ('succeeded','failed'),state,NULL),
			IF(state IN ('succeeded','failed'),attempts,NULL),IF(state IN ('succeeded','failed'),last_error,NULL)
		FROM db3_go_jobs WHERE id=?
		ON DUPLICATE KEY UPDATE job_id=db3_go_queue_receipts.job_id`, metadata, jobID)
	return err
}

const recordReceipt = `UPDATE db3_go_jobs j INNER JOIN db3_go_queue_receipts r ON r.job_id=j.id
	SET r.status=j.state,r.attempts=j.attempts,r.last_error=j.last_error WHERE r.status IS NULL AND `

// settleReceipt publishes the delivery's final state in the same transaction as its lease settlement.
func (transaction *Transaction) settleReceipt(ctx context.Context, lease Lease) error {
	if !lease.retainReceipt {
		return nil
	}
	_, err := transaction.tx.ExecContext(ctx, recordReceipt+`j.id=? AND j.state IN ('succeeded','failed')`, lease.ID)
	return err
}
