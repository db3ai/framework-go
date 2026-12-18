package ai

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/queue"
)

// queuedWallet selects the payer from the scope saved when the turn was admitted.
func (service *QueuedAgents) queuedWallet(scope ConversationScope) (billing.Wallet, bool) {
	if service.options.Credits == nil {
		return billing.Wallet{}, false
	}
	return service.options.Credits.Wallet(scope)
}

// settleClosedCredits charges only the saved usage of a terminal turn under its original receipt.
func (service *QueuedAgents) settleClosedCredits(ctx context.Context, turn conversationTurn, scope ConversationScope) error {
	wallet, paid := service.queuedWallet(scope)
	if !paid {
		return errors.New("queued AI credit policy is unavailable for a pending settlement")
	}
	usage, err := service.store.Usage(ctx, scope, turn.conversationID, turn.requestID)
	if err != nil {
		return err
	}
	_, err = service.options.Credits.settle(ctx, wallet, scope.Agent, turn.requestID, usage.KnownCostUSD)
	return err
}

// acknowledgeClosedCredits keeps the delivery recoverable until the saved outcome has been charged.
func (service *QueuedAgents) acknowledgeClosedCredits(ctx context.Context, lease queue.Lease, turn conversationTurn, scope ConversationScope, status string) error {
	settlement := service.settleClosedCredits(ctx, turn, scope)
	// The marker and acknowledgement share a commit. A worker dying after the debit
	// can therefore repeat the ledger operation under the same receipt.
	transaction, err := service.store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	if settlement != nil {
		if err := transaction.Defer(ctx, lease, service.creditRetryDelay()); err != nil {
			return err
		}
	} else {
		if status == "cancelled" || status == "completed" {
			err = transaction.Finish(ctx, lease, true, 0)
		} else {
			err = transaction.Fail(ctx, lease)
		}
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_queued_runs SET credit_pending=FALSE WHERE request_id=? AND job_id=?", turn.requestID, lease.ID); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if settlement != nil {
		slog.WarnContext(ctx, "Queued AI credit settlement deferred", "requestId", turn.requestID)
		service.store.notifyQueue(ctx, lease.Queue)
	}
	return nil
}

// creditRetryDelay avoids repeatedly reserving a delivery during a billing outage.
func (service *QueuedAgents) creditRetryDelay() time.Duration {
	return max(time.Second, service.options.RetryAfter)
}
