package network

import (
	"context"
	"io"
	"sync"
)

// Body is a decoded reader with a cumulative byte ceiling and an owned deadline.
// Read and Limit have one caller. Close may interrupt a pending read.
type Body struct {
	source  io.ReadCloser
	ctx     context.Context
	cancel  context.CancelFunc
	maximum int64
	length  int64
	used    int64
	end     error

	closed   sync.Once
	closeErr error
}

// Limit tightens the existing ceiling without granting additional bytes or time.
func (body *Body) Limit(maximum int64) error {
	body.maximum = min(body.maximum, maximum)
	if body.maximum < 1 || body.used > body.maximum || body.length > body.maximum {
		body.finish(ErrBodyLimit)
		return ErrBodyLimit
	}
	return nil
}

// Read returns at most the allowed decoded bytes and aborts at the first excess byte.
func (body *Body) Read(output []byte) (int, error) {
	if body.end != nil {
		return 0, body.end
	}
	if err := body.ctx.Err(); err != nil {
		return 0, body.finish(classifyNetworkError(body.ctx, err))
	}
	if body.length > body.maximum {
		return 0, body.finish(ErrBodyLimit)
	}
	if len(output) == 0 {
		return 0, nil
	}
	remaining := body.maximum - body.used
	if remaining == 0 {
		var excess [1]byte
		count, err := body.source.Read(excess[:])
		if count > 0 {
			return 0, body.finish(ErrBodyLimit)
		}
		return 0, body.finishRead(err)
	}
	count, err := body.source.Read(output[:min(int64(len(output)), remaining)])
	body.used += int64(count)
	return count, body.finishRead(err)
}

// finishRead releases the HTTP stream after completion or any read failure.
func (body *Body) finishRead(err error) error {
	if err == nil {
		return nil
	}
	if err != io.EOF {
		err = classifyNetworkError(body.ctx, err)
	}
	return body.finish(err)
}

// finish preserves the first terminal result for later reads and releases the connection.
func (body *Body) finish(err error) error {
	body.end = err
	_ = body.Close()
	return err
}

// Close releases the upstream body and its operation timer.
func (body *Body) Close() error {
	body.closed.Do(func() {
		body.cancel()
		body.closeErr = body.source.Close()
	})
	return body.closeErr
}
