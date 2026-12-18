package db

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-sql-driver/mysql"
)

// QueryEvent is one completed database operation as accepted by db3 Devtools.
type QueryEvent struct {
	Type          string    `json:"type"`
	ID            string    `json:"id"`
	Source        string    `json:"source"`
	Timestamp     time.Time `json:"timestamp"`
	Category      string    `json:"category,omitempty"`
	SQL           string    `json:"sql"`
	DurationMS    float64   `json:"durationMs"`
	Status        string    `json:"status"`
	Bindings      []any     `json:"bindings,omitempty"`
	ErrorMessage  string    `json:"errorMessage,omitempty"`
	TransactionID string    `json:"transactionId,omitempty"`
	ConnectionID  string    `json:"connectionId,omitempty"`
}

// QueryMonitorOptions sets bounded retention, timing and explicit binding capture.
type QueryMonitorOptions struct {
	Source          string
	MaxEntries      int
	SlowMS          float64
	IncludeBindings bool
	Dispatch        func(QueryEvent)
}

// QueryMonitor records completed SQL without taking ownership of the application's database.
type QueryMonitor struct {
	options    QueryMonitorOptions
	lock       sync.Mutex
	events     []QueryEvent
	position   int
	listeners  map[uint64]func(QueryEvent)
	listenerID uint64
	sequence   atomic.Uint64
	prefix     string
}

type queryCategoryKey struct{}

// WithQueryMonitorCategory associates a stable framework operation with subsequent database queries.
func WithQueryMonitorCategory(ctx context.Context, category string) context.Context {
	return context.WithValue(ctx, queryCategoryKey{}, category)
}

// NewQueryMonitor creates one monitor for a pool, using bounded development defaults.
func NewQueryMonitor(options QueryMonitorOptions) *QueryMonitor {
	if options.Source == "" {
		options.Source = "app"
	}
	if options.MaxEntries <= 0 {
		options.MaxEntries = 500
	}
	if options.SlowMS < 0 || math.IsInf(options.SlowMS, 0) || math.IsNaN(options.SlowMS) {
		options.SlowMS = 0
	}
	prefix := strconv.FormatInt(time.Now().UnixNano(), 36)
	if id, err := NewID(); err == nil {
		prefix = id
	}
	return &QueryMonitor{options: options, listeners: make(map[uint64]func(QueryEvent)), prefix: prefix}
}

// Recent returns an independent oldest-first snapshot of retained events.
func (monitor *QueryMonitor) Recent() []QueryEvent {
	monitor.lock.Lock()
	defer monitor.lock.Unlock()
	events := make([]QueryEvent, 0, len(monitor.events))
	for index := range len(monitor.events) {
		events = append(events, cloneQueryEvent(monitor.events[(monitor.position+index)%len(monitor.events)]))
	}
	return events
}

// Clear removes retained observations without affecting subscribers.
func (monitor *QueryMonitor) Clear() {
	monitor.lock.Lock()
	defer monitor.lock.Unlock()
	clear(monitor.events)
	monitor.events = monitor.events[:0]
	monitor.position = 0
}

// Subscribe listens to completed retained queries and returns an idempotent removal function.
func (monitor *QueryMonitor) Subscribe(listener func(QueryEvent)) func() {
	monitor.lock.Lock()
	id := monitor.listenerID
	monitor.listenerID++
	monitor.listeners[id] = listener
	monitor.lock.Unlock()
	return func() {
		monitor.lock.Lock()
		delete(monitor.listeners, id)
		monitor.lock.Unlock()
	}
}

// id assigns query and connection identities without performing application I/O.
func (monitor *QueryMonitor) id() string {
	return monitor.prefix + "-" + strconv.FormatUint(monitor.sequence.Add(1), 36)
}

// complete applies the timing policy and retains only completed observations.
func (monitor *QueryMonitor) complete(
	ctx context.Context, start time.Time, sql, connection, transaction string, bindings []any, err error,
) {
	duration := math.Round(float64(time.Since(start))/float64(time.Millisecond)*10) / 10
	if duration < monitor.options.SlowMS || errors.Is(err, driver.ErrSkip) || errors.Is(err, driver.ErrBadConn) {
		return
	}
	category, _ := ctx.Value(queryCategoryKey{}).(string)
	event := QueryEvent{
		Type: "db.query", ID: monitor.id(), Source: monitor.options.Source, Timestamp: time.Now().UTC(),
		Category: category, SQL: sql, DurationMS: duration, Status: "ok", Bindings: bindings,
		ConnectionID: connection, TransactionID: transaction,
	}
	if err != nil {
		event.Status = "error"
		var databaseError *mysql.MySQLError
		if errors.As(err, &databaseError) {
			event.ErrorMessage = fmt.Sprintf("MariaDB rejected the query (%d)", databaseError.Number)
		} else {
			event.ErrorMessage = "database query failed"
		}
	}
	monitor.lock.Lock()
	if len(monitor.events) < monitor.options.MaxEntries {
		monitor.events = append(monitor.events, event)
	} else {
		monitor.events[monitor.position] = event
		monitor.position = (monitor.position + 1) % len(monitor.events)
	}
	listeners := make([]func(QueryEvent), 0, len(monitor.listeners)+1)
	for _, listener := range monitor.listeners {
		listeners = append(listeners, listener)
	}
	if monitor.options.Dispatch != nil {
		listeners = append(listeners, monitor.options.Dispatch)
	}
	monitor.lock.Unlock()
	for _, listener := range listeners {
		notifyQueryListener(listener, cloneQueryEvent(event))
	}
}

// notifyQueryListener isolates developer tooling panics from the caller's completed query.
func notifyQueryListener(listener func(QueryEvent), event QueryEvent) {
	defer func() { _ = recover() }()
	listener(event)
}

// cloneQueryEvent keeps a subscriber from modifying retained or dispatched bindings.
func cloneQueryEvent(event QueryEvent) QueryEvent {
	if event.Bindings != nil {
		event.Bindings = append([]any(nil), event.Bindings...)
	}
	return event
}

// DefaultQueryMonitorOptions reads the shared development and production opt-ins.
func DefaultQueryMonitorOptions(getenv func(string) string) (QueryMonitorOptions, bool) {
	env := strings.ToLower(strings.TrimSpace(getenv("NODE_ENV")))
	mode := strings.ToLower(strings.TrimSpace(getenv("PLATFORM_QUERY_MONITOR")))
	local := env == "development" || env == "dev" || env == "local"
	switch mode {
	case "off", "false", "0":
		return QueryMonitorOptions{}, false
	case "1", "true", "on", "dev", "slow", "full":
	default:
		if !local {
			return QueryMonitorOptions{}, false
		}
		mode = "dev"
	}
	source := getenv("PLATFORM_QUERY_MONITOR_SOURCE")
	if source == "" {
		source = getenv("npm_package_name")
	}
	bindings := mode == "full" || mode != "slow" && (local || env == "test")
	switch strings.ToLower(strings.TrimSpace(getenv("PLATFORM_QUERY_MONITOR_BINDINGS"))) {
	case "1", "true", "on", "yes":
		bindings = true
	case "0", "false", "off", "no":
		bindings = false
	}
	max, _ := strconv.Atoi(strings.TrimSpace(getenv("PLATFORM_QUERY_MONITOR_MAX")))
	slow, err := strconv.ParseFloat(strings.TrimSpace(getenv("PLATFORM_QUERY_MONITOR_SLOW_MS")), 64)
	if err != nil && mode == "slow" {
		slow = 100
	}
	return QueryMonitorOptions{Source: source, MaxEntries: max, SlowMS: slow, IncludeBindings: bindings}, true
}
