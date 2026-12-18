// Package logging configures application-owned structured logs and their destinations.
package logging

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
)

const (
	trace  = slog.LevelDebug - 4
	fatal  = slog.LevelError + 4
	silent = slog.Level(127)
)

// Options selects an application's destinations and policy. Empty text options
// use db3's process environment. Console defaults to standard output.
type Options struct {
	Source         string
	Environment    string
	Level          string
	Format         string
	File           string
	Console        io.Writer
	DisableConsole bool
	Devtools       *bool
	Redact         []string
	// Transports replaces the process destinations when non-nil. An empty slice disables delivery.
	Transports []TransportOptions
}

// Log owns one structured logger, its dynamically adjustable level and all opened destinations.
type Log struct {
	logger *slog.Logger
	level  *slog.LevelVar
	output *destinations
}

// Open resolves explicit settings and then the process environment. Application
// code can share the returned slog logger with existing framework handlers.
func Open(options Options) (*Log, error) {
	environment := configured(options.Environment, "NODE_ENV", "development")
	source := configured(options.Source, "PLATFORM_LOG_SOURCE", configured("", "npm_package_name", "app"))
	minimum := "info"
	if environment == "test" {
		minimum = "silent"
	}
	level, err := parseLevel(configured(options.Level, "PLATFORM_LOG_LEVEL", minimum))
	if err != nil {
		return nil, err
	}
	format := configured(options.Format, "PLATFORM_LOG_FORMAT", "auto")
	if format != "auto" && format != "json" && format != "pretty" {
		return nil, errors.New("invalid PLATFORM_LOG_FORMAT; expected auto, pretty or json")
	}

	output := &destinations{redact: redactionPaths(options.Redact), done: make(chan struct{})}
	if level != silent {
		if err := output.open(options, level, format, environment); err != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			return nil, errors.Join(err, output.close(cleanup))
		}
	}

	threshold := new(slog.LevelVar)
	threshold.Set(level)
	hostname, _ := os.Hostname()
	handler := slog.NewJSONHandler(output, &slog.HandlerOptions{
		Level: threshold, ReplaceAttr: wireAttribute,
	})
	logger := slog.New(emailContextHandler{handler}).With("pid", os.Getpid(), "hostname", hostname, "source", source, "environment", environment)
	return &Log{logger: logger, level: threshold, output: output}, nil
}

// Logger returns the slog logger used to emit records and derive bound children.
func (log *Log) Logger() *slog.Logger {
	return log.logger
}

// SetLevel updates the severity filter shared by existing child loggers.
func (log *Log) SetLevel(name string) error {
	level, err := parseLevel(name)
	if err == nil {
		log.level.Set(level)
	}
	return err
}

// Close stops admission and drains all owned destinations within ctx.
func (log *Log) Close(ctx context.Context) error {
	return log.output.close(ctx)
}

// configured resolves explicit text before the environment or default.
func configured(value, name, fallback string) string {
	if value != "" {
		return value
	}
	if value, found := os.LookupEnv(name); found {
		return value
	}
	return fallback
}

// parseLevel validates the shared minimum level without echoing its input.
func parseLevel(value string) (slog.Level, error) {
	switch value {
	case "trace":
		return trace, nil
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	case "fatal":
		return fatal, nil
	case "silent":
		return silent, nil
	default:
		return 0, errors.New("invalid PLATFORM_LOG_LEVEL; expected trace, debug, info, warn, error, fatal or silent")
	}
}

// interactive identifies environments that opt into local development diagnostics.
func interactive(environment string) bool {
	switch strings.ToLower(strings.TrimSpace(environment)) {
	case "development", "dev", "local":
		return true
	default:
		return false
	}
}

// terminal identifies a terminal-like file using the standard library. Forced
// formats remain available when a process uses a console adapter or redirected output.
func terminal(writer io.Writer) bool {
	file, ok := writer.(*os.File)
	if !ok {
		return false
	}
	info, err := file.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0 && os.Getenv("TERM") != "" && os.Getenv("TERM") != "dumb"
}

// devtoolsEnabled applies the same explicit opt-in and local environment defaults as db3.
func devtoolsEnabled(enabled *bool, environment string) bool {
	if enabled != nil {
		return *enabled
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("PLATFORM_LOG_DEVTOOLS"))) {
	case "true", "1", "yes", "on":
		return true
	case "":
		return interactive(environment)
	default:
		return false
	}
}

// wireAttribute gives the standard handler db3's timestamp, severity and message names.
func wireAttribute(groups []string, attribute slog.Attr) slog.Attr {
	if len(groups) != 0 {
		return attribute
	}
	switch attribute.Key {
	case slog.TimeKey:
		if attribute.Value.Kind() == slog.KindTime {
			return slog.Int64("time", attribute.Value.Time().UnixMilli())
		}
	case slog.LevelKey:
		if level, ok := attribute.Value.Any().(slog.Level); ok {
			return slog.Int("level", numericLevel(level))
		}
	case slog.MessageKey:
		attribute.Key = "msg"
	}
	return attribute
}

// numericLevel translates slog's level scale to the db3 wire envelope.
func numericLevel(level slog.Level) int {
	return max(1, min(6, (int(level)+12)/4)) * 10
}
