package ai

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"
)

// DefaultProviderInactivityTimeout is the longest wait for a provider to send headers or another chunk.
const DefaultProviderInactivityTimeout = 4 * time.Minute

// ProviderInactivityCode is the stable diagnostic exposed to authorized callers.
const ProviderInactivityCode = "ai_provider_inactivity_timeout"

// ProviderInactivityError identifies a stalled HTTP provider and whether it already sent a stream event.
type ProviderInactivityError struct {
	Timeout       time.Duration
	OutputStarted bool
}

// Error reports the configured limit without including provider-supplied content.
func (failure *ProviderInactivityError) Error() string {
	wait := fmt.Sprintf("%dms", failure.Timeout.Milliseconds())
	if failure.Timeout >= time.Second {
		wait = fmt.Sprintf("%gs", math.Round(failure.Timeout.Seconds()*10)/10)
	}
	message := "AI provider sent nothing for " + wait + "; the request appears stuck."
	if failure.OutputStarted {
		message += " This run stopped to prevent unsafe replay."
	}
	return message
}

// providerTimeoutAfterOutput preserves the transport diagnostic and prevents replay of accepted events.
func providerTimeoutAfterOutput(err error, observed bool) error {
	var timeout *ProviderInactivityError
	if errors.As(err, &timeout) && observed && !timeout.OutputStarted {
		return &ProviderInactivityError{Timeout: timeout.Timeout, OutputStarted: true}
	}
	return err
}

// providerOutputInterrupted identifies a failure that must end its owning agent run.
func providerOutputInterrupted(err error) bool {
	var timeout *ProviderInactivityError
	return errors.As(err, &timeout) && timeout.OutputStarted
}

// WithInactivityTimeout configures the wait for each provider read without changing caller deadlines.
func (provider *ChatProvider) WithInactivityTimeout(timeout time.Duration) (*ChatProvider, error) {
	if timeout < time.Millisecond {
		return nil, errors.New("AI provider inactivity timeout must be at least one millisecond")
	}
	configured := *provider
	configured.inactivity = timeout
	return &configured, nil
}

// providerIO owns the cancelable request and limits active waits for provider bytes.
type providerIO struct {
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timeout time.Duration
}

// wait aborts a slow read and joins a timer that fired concurrently with a successful read.
func (call *providerIO) wait(work func() error) error {
	if cause := context.Cause(call.ctx); cause != nil {
		return cause
	}
	fired := make(chan struct{})
	timer := time.AfterFunc(call.timeout, func() {
		call.cancel(&ProviderInactivityError{Timeout: call.timeout})
		close(fired)
	})
	defer timer.Stop()
	err := work()
	if !timer.Stop() {
		<-fired
	}
	if cause := context.Cause(call.ctx); cause != nil {
		return cause
	}
	return err
}

// sendHTTP installs the same progress boundary for JSON, SSE and file uploads.
func (provider *ChatProvider) sendHTTP(request *http.Request) (*http.Response, error) {
	ctx, cancel := context.WithCancelCause(request.Context())
	call := &providerIO{ctx: ctx, cancel: cancel, timeout: provider.inactivity}
	var response *http.Response
	err := call.wait(func() (err error) {
		response, err = provider.client.Do(request.WithContext(ctx))
		return err
	})
	if err != nil {
		cancel(nil)
		if response != nil {
			_ = response.Body.Close()
		}
		return response, err
	}
	response.Body = &providerResponseBody{ReadCloser: response.Body, call: call}
	return response, nil
}

// providerResponseBody measures reads only while the caller is waiting on the provider.
type providerResponseBody struct {
	io.ReadCloser
	call *providerIO
}

// Read starts a fresh idle timer and retains the byte count when the transport returns a partial read.
func (body *providerResponseBody) Read(target []byte) (count int, readErr error) {
	err := body.call.wait(func() error {
		count, readErr = body.ReadCloser.Read(target)
		return readErr
	})
	return count, err
}

// Close releases the transport and any request-scoped cancellation resources.
func (body *providerResponseBody) Close() error {
	body.call.cancel(nil)
	return body.ReadCloser.Close()
}
