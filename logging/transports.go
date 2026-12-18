package logging

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/db3ai/framework-go/internal/devtools"
)

const shutdownTimeout = 5 * time.Second

// TransportKind identifies one explicitly selected log destination.
type TransportKind string

const (
	ConsoleTransport  TransportKind = "console"
	FileTransport     TransportKind = "file"
	DevtoolsTransport TransportKind = "devtools"
	CustomTransport   TransportKind = "custom"
	EmailTransport    TransportKind = "email"
)

// Transport accepts complete, sanitized JSON lines. Write should accept records
// promptly. Use a bounded delivery queue when writing to a remote destination.
// The logger calls Flush and the optional Close(context.Context) at shutdown.
type Transport interface {
	Write(line string) error
	Flush(ctx context.Context) error
}

// TransportOptions describes an owned destination. Level defaults to the
// application's starting level, or error for the email destination.
type TransportOptions struct {
	Kind        TransportKind
	Level       string
	Destination string
	DevtoolsURL string
	Create      func() (Transport, error)
	Email       *EmailOptions
}

// destination stores the prepared rule and operations for one owned sink.
type destination struct {
	minimum int64
	email   bool
	write   func([]byte, map[string]any) error
	close   func(context.Context) error
}

// open validates and opens the selected routes in declaration order.
func (output *destinations) open(options Options, level slog.Level, format, environment string) error {
	routes := options.Transports
	if routes == nil {
		routes = defaultTransports(options, environment)
		level = trace
	}
	consoleCount := 0
	for _, route := range routes {
		switch route.Kind {
		case ConsoleTransport:
			consoleCount++
		case FileTransport, DevtoolsTransport, CustomTransport, EmailTransport:
		default:
			return errors.New("unknown logging transport type")
		}
		minimum, err := transportLevel(route, level)
		if err != nil {
			return err
		}
		if consoleCount > 1 {
			return errors.New("configure at most one console log transport")
		}
		if minimum == silent {
			continue
		}
		prepared, err := openTransport(route, options.Console, format, environment)
		if err != nil {
			return err
		}
		prepared.minimum = int64(numericLevel(minimum))
		output.routes = append(output.routes, prepared)
	}
	return nil
}

// defaultTransports preserves the environment policy for an omitted destination list.
func defaultTransports(options Options, environment string) []TransportOptions {
	var routes []TransportOptions
	if !options.DisableConsole {
		routes = append(routes, TransportOptions{Kind: ConsoleTransport})
	}
	if file := configured(options.File, "PLATFORM_LOG_FILE", ""); file != "" {
		routes = append(routes, TransportOptions{Kind: FileTransport, Destination: file})
	}
	if devtoolsEnabled(options.Devtools, environment) {
		routes = append(routes, TransportOptions{Kind: DevtoolsTransport})
	}
	return routes
}

// transportLevel validates explicit thresholds and resolves kind-specific defaults.
func transportLevel(options TransportOptions, inherited slog.Level) (slog.Level, error) {
	if options.Level != "" {
		return parseLevel(options.Level)
	}
	if options.Kind == EmailTransport {
		return slog.LevelError, nil
	}
	return inherited, nil
}

// openTransport constructs one active destination without resolving disabled providers.
func openTransport(options TransportOptions, console io.Writer, format, environment string) (destination, error) {
	switch options.Kind {
	case ConsoleTransport:
		if console == nil {
			console = os.Stdout
		}
		pretty := format == "pretty" || format == "auto" && interactive(environment) && terminal(console)
		return destination{write: func(line []byte, record map[string]any) error {
			if pretty {
				line = []byte(prettyRecord(record))
			}
			_, err := console.Write(line)
			return transportError(err, "log console write failed")
		}}, nil
	case FileTransport:
		if err := os.MkdirAll(filepath.Dir(options.Destination), 0o755); err != nil {
			return destination{}, errors.New("log directory creation failed")
		}
		file, err := os.OpenFile(options.Destination, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			return destination{}, errors.New("log file open failed")
		}
		return destination{
			write: func(line []byte, _ map[string]any) error {
				_, err := file.Write(line)
				return transportError(err, "log file write failed")
			},
			close: func(context.Context) error { return transportError(file.Close(), "log file close failed") },
		}, nil
	case DevtoolsTransport:
		url := options.DevtoolsURL
		if url == "" {
			url = devtools.EventsURL(os.Getenv)
		}
		dispatcher, err := devtools.New[json.RawMessage](devtools.Options{URL: url}, nil)
		if err != nil {
			return destination{}, errors.New("log Devtools transport open failed")
		}
		return destination{
			write: func(_ []byte, record map[string]any) error {
				event, err := developmentEvent(record)
				if err == nil {
					dispatcher.Dispatch(event)
				}
				return transportError(err, "log Devtools event serialization failed")
			},
			close: dispatcher.Close,
		}, nil
	case CustomTransport:
		return openCustomTransport(options.Create)
	case EmailTransport:
		return openEmailTransport(options.Email)
	default:
		return destination{}, errors.New("unknown logging transport type")
	}
}

// openCustomTransport owns the application sink and hides its private error details.
func openCustomTransport(create func() (Transport, error)) (destination, error) {
	if create == nil {
		return destination{}, errors.New("custom log transport requires a factory")
	}
	transport, err := create()
	if err != nil || transport == nil {
		return destination{}, errors.New("custom log transport open failed")
	}
	return destination{
		write: func(line []byte, _ map[string]any) error {
			return transportError(transport.Write(strings.TrimSuffix(string(line), "\n")), "custom log transport write failed")
		},
		close: func(ctx context.Context) error {
			flushErr := transportError(transport.Flush(ctx), "custom log transport flush failed")
			if closer, ok := transport.(interface{ Close(context.Context) error }); ok {
				return errors.Join(flushErr, transportError(closer.Close(ctx), "custom log transport close failed"))
			}
			return flushErr
		},
	}, nil
}

// transportError retains the operation category without passing through private diagnostics.
func transportError(err error, summary string) error {
	if err != nil {
		return errors.New(summary)
	}
	return nil
}
