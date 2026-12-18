package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/db3ai/framework-go/internal/ulid"
)

// destinations serializes writes and releases owned resources without closing the console.
type destinations struct {
	mu       sync.Mutex
	routes   []destination
	redact   [][]string
	closed   bool
	done     chan struct{}
	closeErr error
}

// Write fans one redacted record out to every eligible destination.
func (output *destinations) Write(line []byte) (int, error) {
	if len(line) > 256*1024 {
		return 0, errors.New("log record exceeds its byte budget")
	}
	var record map[string]any
	decoder := json.NewDecoder(bytes.NewReader(line))
	decoder.UseNumber()
	if err := decoder.Decode(&record); err != nil {
		return 0, errors.New("invalid application log record")
	}
	fromEmail := removeCredentials(record)
	for _, path := range output.redact {
		removePath(record, path)
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return 0, errors.New("log serialization failed")
	}
	encoded = append(encoded, '\n')

	output.mu.Lock()
	defer output.mu.Unlock()
	if output.closed {
		return 0, os.ErrClosed
	}
	level, _ := severity(record)
	var failures error
	for _, route := range output.routes {
		if level >= route.minimum && !(route.email && fromEmail) {
			if err := route.write(encoded, record); err != nil {
				failures = errors.Join(failures, err)
				fmt.Fprintln(os.Stderr, "[logging]", err)
			}
		}
	}
	return len(line), failures
}

// close stops admission once and lets each destination drain independently.
func (output *destinations) close(ctx context.Context) error {
	output.mu.Lock()
	if !output.closed {
		output.closed = true
		go output.drain(ctx)
	}
	output.mu.Unlock()
	select {
	case <-output.done:
		return output.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// drain closes every owned destination once, even if another fails or times out.
func (output *destinations) drain(ctx context.Context) {
	results := make(chan error, len(output.routes))
	for _, route := range output.routes {
		if route.close != nil {
			go func() { results <- route.close(ctx) }()
		} else {
			results <- nil
		}
	}
	for range output.routes {
		output.closeErr = errors.Join(output.closeErr, <-results)
	}
	close(output.done)
}

// severity reads the numeric db3 level and its standard display name.
func severity(record map[string]any) (int64, string) {
	if number, ok := record["level"].(json.Number); ok {
		if level, err := number.Int64(); err == nil {
			switch level {
			case 10:
				return level, "trace"
			case 20:
				return level, "debug"
			case 40:
				return level, "warn"
			case 50:
				return level, "error"
			case 60:
				return level, "fatal"
			}
		}
	}
	return 30, "info"
}

// eventTime reads an epoch-millisecond timestamp in UTC.
func eventTime(record map[string]any) time.Time {
	if number, ok := record["time"].(json.Number); ok {
		if milliseconds, err := number.Int64(); err == nil {
			return time.UnixMilli(milliseconds).UTC()
		}
	}
	return time.Now().UTC()
}

// prettyRecord presents the sanitized message and its structured context.
func prettyRecord(record map[string]any) string {
	_, level := severity(record)
	timestamp := eventTime(record).Format("15:04:05.000")
	source, _ := record["source"].(string)
	message, _ := record["msg"].(string)
	fields := recordContext(record)
	for _, key := range []string{"source", "hostname", "pid", "environment"} {
		delete(fields, key)
	}
	if len(fields) == 0 {
		return fmt.Sprintf("[%s] %s %s: %s\n", timestamp, strings.ToUpper(level), source, message)
	}
	details, _ := json.Marshal(fields)
	return fmt.Sprintf("[%s] %s %s: %s %s\n", timestamp, strings.ToUpper(level), source, message, details)
}

// recordContext copies attributes without the fields represented separately in each output.
func recordContext(record map[string]any) map[string]any {
	fields := make(map[string]any, len(record))
	for key, value := range record {
		switch key {
		case "level", "time", "msg":
		default:
			fields[key] = value
		}
	}
	return fields
}

// developmentEvent serializes one already-redacted record for the shared Devtools endpoint.
func developmentEvent(record map[string]any) (json.RawMessage, error) {
	level, label := severity(record)
	source, _ := record["source"].(string)
	if strings.TrimSpace(source) == "" {
		source = "app"
	}
	message, _ := record["msg"].(string)
	id, err := ulid.New()
	if err != nil {
		return nil, err
	}
	event := recordContext(record)
	event["type"] = "log"
	event["id"] = id
	event["source"] = source
	event["timestamp"] = eventTime(record).Format(time.RFC3339Nano)
	event["level"] = label
	event["numericLevel"] = level
	event["message"] = message
	return json.Marshal(event)
}
