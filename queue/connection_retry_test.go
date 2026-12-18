package queue

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// TestConnectionRetrySeparatesTransportFromQueueFailures keeps schema and mixed
// failures visible while giving disconnections one bounded reconnect deadline.
func TestConnectionRetrySeparatesTransportFromQueueFailures(t *testing.T) {
	var retry connectionRetry
	disconnected := fmt.Errorf("could not claim: %w", driver.ErrBadConn)
	unknownTable := &mysql.MySQLError{Number: 1146, SQLState: [5]byte{'4', '2', 'S', '0', '2'}}
	if retry.failed(context.Background(), errors.Join(disconnected, unknownTable)) {
		t.Fatal("a connection failure must not hide a schema failure")
	}
	if !retry.failed(t.Context(), errors.Join(disconnected, mysql.ErrInvalidConn)) {
		t.Fatal("the worker did not recognize the interrupted connection")
	}
	before := retry.next
	if !retry.failed(t.Context(), disconnected) || !retry.next.Equal(before) {
		t.Fatal("another failed slot extended an already scheduled reconnect")
	}
	retry.next = time.Now().Add(-time.Second)
	retry.delay = 4 * time.Second
	if !retry.failed(t.Context(), disconnected) || retry.delay != 4*time.Second {
		t.Fatal("the reconnect delay exceeded its upper bound")
	}
	retry.restored()
	if !retry.next.IsZero() || retry.delay != 0 {
		t.Fatal("a successful operation should restore normal wakeups")
	}
}
