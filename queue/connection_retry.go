package queue

import (
	"context"
	"database/sql/driver"
	"errors"
	"log/slog"
	"net"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

// connectionRetry coalesces database failures into one bounded reconnect delay.
type connectionRetry struct {
	next  time.Time
	delay time.Duration
}

// failed schedules a fresh operation only for connection failures.
func (retry *connectionRetry) failed(ctx context.Context, err error) bool {
	if !connectionUnavailable(err) {
		return false
	}
	now := time.Now()
	if retry.next.After(now) {
		return true
	}
	if retry.delay == 0 && ctx.Err() == nil {
		slog.WarnContext(ctx, "[queue] MariaDB connection unavailable. Waiting to reconnect.")
	}
	retry.delay = min(max(2*retry.delay, 250*time.Millisecond), 4*time.Second)
	retry.next = now.Add(retry.delay)
	return true
}

// restored resets the delay as soon as a new queue operation succeeds.
func (retry *connectionRetry) restored() {
	*retry = connectionRetry{}
}

// connectionUnavailable classifies driver and socket failures. A joined failure
// is retryable only when each cause is a connection failure.
func connectionUnavailable(err error) bool {
	switch failure := err.(type) {
	case interface{ Unwrap() []error }:
		causes := failure.Unwrap()
		for _, cause := range causes {
			if !connectionUnavailable(cause) {
				return false
			}
		}
		return len(causes) > 0
	case *mysql.MySQLError:
		return strings.HasPrefix(string(failure.SQLState[:]), "08") ||
			failure.Number == 1040 || failure.Number == 1053 || failure.Number == 1927
	case *net.OpError:
		return failure.Op == "dial" || failure.Op == "read" || failure.Op == "write"
	}
	if cause := errors.Unwrap(err); cause != nil {
		return connectionUnavailable(cause)
	}
	return errors.Is(err, driver.ErrBadConn) || errors.Is(err, mysql.ErrInvalidConn) ||
		errors.Is(err, context.DeadlineExceeded)
}
