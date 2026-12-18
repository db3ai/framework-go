package redis

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/gomodule/redigo/redis"
)

// Selection describes an ordered list of queues or discovery of all nonexcluded queues.
type Selection struct {
	Names   []string
	All     bool
	Exclude []string
}

var deadlineOperation = redis.NewScript(-1, waitDeadlineScript)

// WaitForWork waits for a push, a retry, an expiring reservation, or cancellation.
// A positive limit bounds the wait. Zero waits for events or stored deadlines.
// The caller still claims work and enforces its queue selection after waking.
func (driver *Driver) WaitForWork(ctx context.Context, selection Selection, limit time.Duration) error {
	if limit < 0 {
		return errors.New("invalid Redis queue wait limit")
	}
	stream := driver.key("wake")
	cursor, err := driver.wakeCursor(ctx, stream)
	if err != nil {
		return err
	}
	names, err := driver.selectedNames(ctx, selection)
	if err != nil {
		return err
	}
	keys := []any{3 * len(names)}
	for _, name := range names {
		keys = append(keys, driver.queueKey(name, "ready"), driver.queueKey(name, "delayed"), driver.queueKey(name, "reserved"))
	}
	remainingMS, err := redis.Int64(driver.script(ctx, deadlineOperation, keys...))
	if err != nil || remainingMS == 0 {
		return err
	}
	var wakeAt time.Time
	if limit > 0 {
		wakeAt = time.Now().Add(limit)
	}
	if remainingMS > 0 {
		due := time.Now().Add(time.Duration(remainingMS) * time.Millisecond)
		if wakeAt.IsZero() || due.Before(wakeAt) {
			wakeAt = due
		}
	}
	return driver.block(ctx, stream, cursor, wakeAt)
}

// wakeCursor reads before the eligibility check so a push racing the check is observable.
func (driver *Driver) wakeCursor(ctx context.Context, stream string) (string, error) {
	latest, err := redis.Values(driver.command(ctx, "XREVRANGE", stream, "+", "-", "COUNT", 1))
	if err != nil {
		return "", err
	}
	if len(latest) == 0 {
		return "0-0", nil
	}
	entry, err := redis.Values(latest[0], nil)
	if err != nil || len(entry) != 2 {
		return "", ErrUnavailable
	}
	return redis.String(entry[0], nil)
}

// selectedNames shares selection defaults and exclusions with a worker's claim pass.
func (driver *Driver) selectedNames(ctx context.Context, selection Selection) ([]string, error) {
	names := selection.Names
	if selection.All {
		var err error
		names, err = driver.QueueNames(ctx)
		if err != nil {
			return nil, err
		}
	} else if len(names) == 0 {
		names = []string{"default"}
	}
	unique := make([]string, 0, len(names))
	for _, name := range names {
		if !validLabel(name) {
			return nil, errors.New("invalid Redis queue selection")
		}
		if !slices.Contains(unique, name) && !slices.Contains(selection.Exclude, name) {
			unique = append(unique, name)
		}
	}
	return unique, nil
}

// block isolates the stream reader so a wait never monopolizes a command socket.
func (driver *Driver) block(parent context.Context, stream, cursor string, wakeAt time.Time) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(driver.ctx, cancel)
	defer stop()
	var timer <-chan time.Time
	if !wakeAt.IsZero() {
		due := time.NewTimer(time.Until(wakeAt))
		defer due.Stop()
		timer = due.C
	}
	select {
	case driver.waits <- struct{}{}:
		defer func() { <-driver.waits }()
	case <-timer:
		return nil
	case <-ctx.Done():
		return driver.transportError(parent)
	}
	opening, cancelDial := context.WithTimeout(ctx, driver.timeout)
	conn, err := driver.dial(opening, 0)
	cancelDial()
	if err != nil {
		return driver.transportError(parent)
	}
	defer conn.Close()
	var blockMS int64
	if !wakeAt.IsZero() {
		remaining := time.Until(wakeAt)
		if remaining <= 0 {
			return nil
		}
		blockMS = remaining.Milliseconds()
		if remaining%time.Millisecond != 0 {
			blockMS++
		}
		deadlineCtx, cancelRead := context.WithDeadline(ctx, wakeAt.Add(driver.timeout))
		defer cancelRead()
		ctx = deadlineCtx
	}
	if _, err := redis.DoContext(conn, ctx, "XREAD", "BLOCK", blockMS, "COUNT", 1, "STREAMS", stream, cursor); err != nil {
		return driver.transportError(parent)
	}
	return nil
}
