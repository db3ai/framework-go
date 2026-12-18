package db

import "github.com/db3ai/framework-go/internal/devtools"

// QueryDispatcherOptions configures the development event intake and its bounded queue.
type QueryDispatcherOptions = devtools.Options

// QueryDispatcher sends completed query events through one ordered, best-effort HTTP lane.
type QueryDispatcher = devtools.Dispatcher[QueryEvent]

// DevtoolsEventsURL resolves the endpoint shared by current development tooling.
func DevtoolsEventsURL(getenv func(string) string) string {
	return devtools.EventsURL(getenv)
}

// NewQueryDispatcher starts an event-driven sender that owns copies of pending query events.
func NewQueryDispatcher(options QueryDispatcherOptions) (*QueryDispatcher, error) {
	return devtools.New(options, cloneQueryEvent)
}
