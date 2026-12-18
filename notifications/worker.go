package notifications

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/queue"
)

const jobName = "notification.follow-up"
const jobVersion = 1

// FollowUpJob returns the queued notification delivery contract.
func FollowUpJob() queue.JobType {
	return queue.JobType{Name: jobName, Version: jobVersion}
}

// followUp identifies a held history row and carries the channel's rendered transport payload.
type followUp struct {
	NotificationID string          `json:"notificationId"`
	Message        json.RawMessage `json:"message"`
}

// hold commits a pending record and its job together before waking a same-process worker.
func (service *Service) hold(ctx context.Context, entry Record, message json.RawMessage, delay time.Duration) error {
	// Until dispatch commits, a new held record must stay invisible to history and workers.
	transaction, err := service.queue.Begin(ctx, nil)
	if err != nil {
		return err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	entry.Status = Held
	if _, err := recordDelivery(ctx, tx, entry); err != nil {
		return err
	}
	var id string
	err = tx.QueryRowContext(ctx, "SELECT id FROM "+historyTable+" WHERE in_app_id=? AND channel=? FOR UPDATE",
		entry.InAppID, entry.Channel).Scan(&id)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(followUp{NotificationID: id, Message: message})
	if err != nil {
		return err
	}
	if _, err := transaction.Dispatch(ctx, service.options.Queue, jobName, jobVersion, payload, queue.Options{Delay: delay}); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	select {
	case service.wake <- struct{}{}:
	default:
	}
	return nil
}

// WorkOne processes at most one eligible follow-up using the ordinary durable worker.
func (service *Service) WorkOne(ctx context.Context) (bool, error) {
	return service.followUpWorker().ProcessOne(ctx, service.options.Queue)
}

// LeaseHandler exposes the same unread-gated notification delivery to selected pools.
func (service *Service) LeaseHandler() queue.LeaseHandler {
	return service.followUpWorker().LeaseHandler()
}

// followUpWorker builds the fenced worker for a notification attempt.
func (service *Service) followUpWorker() queue.Worker {
	return queue.Worker{
		Queue: service.queue, LeaseFor: time.Minute, RetryAfter: time.Second,
		Handlers: map[queue.JobType]queue.Handler{FollowUpJob(): service.processHeld},
	}
}

// WorkLocal runs an in-process worker driven by committed wakeups and durable deadlines.
func (service *Service) WorkLocal(ctx context.Context) error {
	return service.queue.WorkLocal(ctx, service.options.Queue, service.wake, func(ctx context.Context) (bool, error) {
		processed, err := service.WorkOne(ctx)
		if processed {
			return true, nil // A returned provider failure already has a stored retry outcome.
		}
		return false, err
	})
}

// processHeld atomically decides whether the worker owns delivery or the reader already consumed the item.
func (service *Service) processHeld(ctx context.Context, job queue.Job) error {
	var input followUp
	if err := json.Unmarshal(job.Payload, &input); err != nil || !db.ValidID(input.NotificationID) || !json.Valid(input.Message) {
		return ErrInvalid
	}
	var entry Record
	err := service.pool.QueryRowContext(ctx, "SELECT id,channel,address,in_app_id FROM "+historyTable+
		" WHERE id=? AND in_app_id IS NOT NULL AND status='held'", input.NotificationID).
		Scan(&entry.ID, &entry.Channel, &entry.Address, &entry.InAppID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	driver, present := service.options.Drivers[entry.Channel]
	if !present {
		return ErrInvalid
	}
	claim, err := service.pool.ExecContext(ctx, "UPDATE "+historyTable+` SET status=CASE WHEN EXISTS(
		SELECT 1 FROM `+inapp.MessageTable+` WHERE id=? AND read_at IS NULL AND archived_at IS NULL
		) THEN 'sending' ELSE 'skipped' END,updated_at=UTC_TIMESTAMP(3) WHERE id=? AND status='held'`,
		entry.InAppID, entry.ID)
	if err != nil {
		return err
	}
	changed, err := claim.RowsAffected()
	if err != nil || changed == 0 {
		return err
	}
	if err := service.pool.QueryRowContext(ctx, "SELECT status FROM "+historyTable+" WHERE id=?", entry.ID).Scan(&entry.Status); err != nil {
		return err
	}
	if entry.Status == "skipped" {
		return nil
	}
	_, err = service.send(ctx, entry, driver, input.Message)
	return err
}

// send submits once and records provider acceptance or the retained retry state independently of request cancellation.
func (service *Service) send(ctx context.Context, entry Record, driver Driver, message json.RawMessage) (ProviderResult, error) {
	result, deliveryErr := driver.Send(ctx, entry.Address, message)
	settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if deliveryErr != nil {
		status := "failed"
		if entry.InAppID != "" {
			status = Held
		}
		_, err := service.pool.ExecContext(settle, "UPDATE "+historyTable+
			" SET status=?, error=?,updated_at=UTC_TIMESTAMP(3) WHERE id=? AND status='sending'",
			status, ErrChannelDelivery.Error(), entry.ID)
		return ProviderResult{}, errors.Join(ErrChannelDelivery, err)
	}
	reference := utf16.Encode([]rune(result.ID))
	_, err := service.pool.ExecContext(settle, "UPDATE "+historyTable+
		" SET status='sent', reference=NULLIF(?,''),error=NULL,sent_at=UTC_TIMESTAMP(3),updated_at=UTC_TIMESTAMP(3) WHERE id=? AND status='sending'",
		string(utf16.Decode(reference[:min(len(reference), 255)])), entry.ID)
	return result, err
}
