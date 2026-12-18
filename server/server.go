// Package server owns the serving and graceful shutdown lifecycle for a web role.
package server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/db3ai/framework-go/requestcontext"
)

// Options bounds HTTP handling and graceful shutdown. Zero uses db3 defaults.
type Options struct {
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	DrainTimeout      time.Duration
}

// Serve owns an open listener. Cancellation closes the listener immediately
// and gives outstanding requests a bounded grace period to finish.
func Serve(ctx context.Context, listener net.Listener, handler http.Handler, options Options) error {
	if listener == nil || handler == nil {
		return errors.New("web role requires a listener and handler")
	}
	defer listener.Close()
	if options.ReadHeaderTimeout < 0 || options.ReadTimeout < 0 || options.WriteTimeout < 0 ||
		options.IdleTimeout < 0 || options.DrainTimeout < 0 {
		return errors.New("web role timeouts must be nonnegative")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	server := &http.Server{
		Handler:           WithRequestContext(handler),
		ReadHeaderTimeout: defaultDuration(options.ReadHeaderTimeout, 5*time.Second),
		ReadTimeout:       defaultDuration(options.ReadTimeout, 10*time.Second),
		WriteTimeout:      defaultDuration(options.WriteTimeout, 125*time.Second),
		IdleTimeout:       defaultDuration(options.IdleTimeout, time.Minute),
	}
	finished := make(chan error, 1)
	go func() { finished <- server.Serve(listener) }()
	select {
	case err := <-finished:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultDuration(options.DrainTimeout, 10*time.Second))
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			return errors.Join(err, server.Close())
		}
		if err := <-finished; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

// WithRequestContext wraps a handler with one fresh value scope per incoming HTTP request.
// The request's original deadline and cancellation remain attached to the scope.
func WithRequestContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		next.ServeHTTP(writer, request.WithContext(requestcontext.WithScope(request.Context(), nil)))
	})
}

// defaultDuration chooses the supplied duration or its documented default.
func defaultDuration(value, fallback time.Duration) time.Duration {
	if value == 0 {
		return fallback
	}
	return value
}
