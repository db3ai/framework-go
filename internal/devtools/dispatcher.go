// Package devtools batches structured development events without blocking their producers.
package devtools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// Options configures the development event intake and its bounded queue.
type Options struct {
	URL            string
	Headers        http.Header
	BatchSize      int
	MaxPending     int
	FlushInterval  time.Duration
	RequestTimeout time.Duration
	RetryAfter     time.Duration
}

// Dispatcher sends development events through one ordered, best-effort HTTP lane.
type Dispatcher[T any] struct {
	options Options
	client  *http.Client
	ctx     context.Context
	cancel  context.CancelFunc
	mutex   sync.Mutex
	pending []T
	clone   func(T) T
	closed  bool
	wake    chan struct{}
	done    chan struct{}
}

// EventsURL resolves the endpoint shared by current development tooling.
func EventsURL(getenv func(string) string) string {
	if url := getenv("PLATFORM_DEVTOOLS_EVENTS_URL"); url != "" {
		return url
	}
	host, port := getenv("PLATFORM_DEVTOOLS_HOST"), getenv("PLATFORM_DEVTOOLS_API_PORT")
	if host == "" {
		host = "127.0.0.1"
	}
	if port == "" {
		port = "9998"
	}
	return "http://" + net.JoinHostPort(host, port) + "/api/events"
}

// New starts an event-driven sender that remains idle until records arrive. Supply
// clone when producers may reuse an event's mutable storage after dispatch.
func New[T any](options Options, clone func(T) T) (*Dispatcher[T], error) {
	endpoint, err := url.Parse(options.URL)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil ||
		(endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return nil, errors.New("invalid devtools events URL")
	}
	if options.BatchSize <= 0 {
		options.BatchSize = 25
	}
	if options.MaxPending <= 0 {
		options.MaxPending = 1000
	}
	options.BatchSize = min(options.BatchSize, options.MaxPending)
	if options.FlushInterval <= 0 {
		options.FlushInterval = 100 * time.Millisecond
	}
	if options.RequestTimeout <= 0 {
		options.RequestTimeout = time.Second
	}
	if options.RetryAfter <= 0 {
		options.RetryAfter = time.Second
	}
	options.Headers = options.Headers.Clone()
	ctx, cancel := context.WithCancel(context.Background())
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment}
	if standard, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = standard.Clone()
	}
	if clone == nil {
		clone = func(event T) T { return event }
	}
	dispatcher := &Dispatcher[T]{
		clone:   clone,
		options: options, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{}),
		client: &http.Client{
			Timeout:       options.RequestTimeout,
			Transport:     transport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	go dispatcher.run()
	return dispatcher, nil
}

// Dispatch accepts an event immediately and evicts the oldest pending event on overflow.
func (dispatcher *Dispatcher[T]) Dispatch(event T) {
	dispatcher.mutex.Lock()
	if dispatcher.closed {
		dispatcher.mutex.Unlock()
		return
	}
	if len(dispatcher.pending) == dispatcher.options.MaxPending {
		copy(dispatcher.pending, dispatcher.pending[1:])
		dispatcher.pending[len(dispatcher.pending)-1] = dispatcher.clone(event)
	} else {
		dispatcher.pending = append(dispatcher.pending, dispatcher.clone(event))
	}
	dispatcher.mutex.Unlock()
	dispatcher.signal()
}

// Close stops admission and shares the bounded drain with other close callers.
func (dispatcher *Dispatcher[T]) Close(ctx context.Context) error {
	dispatcher.mutex.Lock()
	dispatcher.closed = true
	dispatcher.mutex.Unlock()
	dispatcher.signal()
	select {
	case <-dispatcher.done:
		return nil
	case <-ctx.Done():
		dispatcher.cancel()
		return ctx.Err()
	}
}

// signal coalesces wakeups so callers never wait for network delivery.
func (dispatcher *Dispatcher[T]) signal() {
	select {
	case dispatcher.wake <- struct{}{}:
	default:
	}
}

// run batches from the first arrival and pauses delivery after a failed POST.
func (dispatcher *Dispatcher[T]) run() {
	defer close(dispatcher.done)
	defer dispatcher.cancel()
	defer dispatcher.client.CloseIdleConnections()
	defer func() {
		dispatcher.mutex.Lock()
		clear(dispatcher.pending)
		dispatcher.pending = nil
		dispatcher.mutex.Unlock()
	}()
	var eligible, retry time.Time
	for dispatcher.ctx.Err() == nil {
		dispatcher.mutex.Lock()
		count, closed := len(dispatcher.pending), dispatcher.closed
		now := time.Now()
		if count == 0 {
			eligible = time.Time{}
		} else if eligible.IsZero() {
			eligible = now.Add(dispatcher.options.FlushInterval)
		}
		ready := count > 0 && (closed || !retry.After(now) &&
			(count >= dispatcher.options.BatchSize || !eligible.After(now)))
		var batch []T
		if ready {
			size := min(count, dispatcher.options.BatchSize)
			batch = append([]T(nil), dispatcher.pending[:size]...)
			clear(dispatcher.pending[:size])
			dispatcher.pending = dispatcher.pending[size:]
			eligible = time.Time{}
		}
		dispatcher.mutex.Unlock()
		if ready {
			if !dispatcher.send(batch) {
				if closed {
					return
				}
				retry = time.Now().Add(dispatcher.options.RetryAfter)
			}
			continue
		}
		if closed {
			return
		}
		var timer *time.Timer
		var timerChannel <-chan time.Time
		if count > 0 {
			deadline := eligible
			if retry.After(deadline) {
				deadline = retry
			}
			timer = time.NewTimer(time.Until(deadline))
			timerChannel = timer.C
		}
		select {
		case <-dispatcher.ctx.Done():
		case <-dispatcher.wake:
		case <-timerChannel:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// send posts one batch and treats a failed destination as an observation failure only.
func (dispatcher *Dispatcher[T]) send(batch []T) bool {
	body, err := json.Marshal(struct {
		Events []T `json:"events"`
	}{Events: batch})
	if err != nil {
		return false
	}
	request, err := http.NewRequestWithContext(dispatcher.ctx, http.MethodPost, dispatcher.options.URL, bytes.NewReader(body))
	if err != nil {
		return false
	}
	request.Header = dispatcher.options.Headers.Clone()
	if request.Header == nil {
		request.Header = make(http.Header)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := dispatcher.client.Do(request)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	return response.StatusCode >= 200 && response.StatusCode < 300
}
