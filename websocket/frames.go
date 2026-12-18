package websocket

import (
	"context"
	"sync"
)

// queuedFrame keeps the admission cost reserved until processing or writing finishes.
type queuedFrame struct {
	payload []byte
	cost    int
}

// frameQueue holds one connection's inbound actions or outbound frames in wire order.
// Storage grows with admitted work and the budget includes the frame taken by the consumer.
type frameQueue struct {
	mu      sync.Mutex
	waiting []queuedFrame
	ready   chan struct{}
	used    int
	closed  bool
}

// newFrameQueue starts empty, independently of the configured upper bound.
func newFrameQueue() frameQueue {
	return frameQueue{ready: make(chan struct{}, 1)}
}

// add admits one frame if its positive cost fits in the remaining budget.
func (queue *frameQueue) add(payload []byte, cost, limit int) bool {
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if queue.closed || cost > limit-queue.used {
		return false
	}
	queue.used += cost
	queue.waiting = append(queue.waiting, queuedFrame{payload: payload, cost: cost})
	select {
	case queue.ready <- struct{}{}:
	default:
	}
	return true
}

// next waits for the next frame while its connection still accepts work.
func (queue *frameQueue) next(ctx context.Context) (queuedFrame, bool) {
	for ctx.Err() == nil {
		queue.mu.Lock()
		if len(queue.waiting) > 0 {
			frame := queue.waiting[0]
			queue.waiting[0] = queuedFrame{}
			if len(queue.waiting) == 1 {
				queue.waiting = queue.waiting[:0]
			} else {
				queue.waiting = queue.waiting[1:]
			}
			queue.mu.Unlock()
			return frame, true
		}
		queue.mu.Unlock()
		select {
		case <-queue.ready:
		case <-ctx.Done():
		}
	}
	return queuedFrame{}, false
}

// release returns the capacity used by a completed frame.
func (queue *frameQueue) release(frame queuedFrame) {
	queue.mu.Lock()
	queue.used -= frame.cost
	queue.mu.Unlock()
}

// discard permanently withdraws admission and releases queued payload references.
func (queue *frameQueue) discard() {
	queue.mu.Lock()
	queue.closed = true
	queue.waiting = nil
	queue.mu.Unlock()
}
