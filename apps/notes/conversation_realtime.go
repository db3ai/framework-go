package notes

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/websocket"
)

// authorizeConversationChannel rechecks the saved actor and current note or workspace ownership.
func (app *HTTP) authorizeConversationChannel(ctx context.Context, access websocket.ChannelAccess) bool {
	view := ai.ConversationView(access.Params["view"])
	if view != ai.ConversationTranscript && view != ai.ConversationStatus {
		return false
	}
	scope, err := app.conversations.OwnedScope(ctx, access.Params["conversationId"], access.UserID, noteAssistant)
	if errors.Is(err, ai.ErrConversationUnavailable) {
		for _, agent := range []string{workspaceFileAssistant, workspaceMemoAssistant} {
			workspace, err := app.conversations.OwnedScope(ctx, access.Params["conversationId"], access.UserID, agent)
			if errors.Is(err, ai.ErrConversationUnavailable) {
				continue
			}
			if err != nil {
				return false
			}
			owned, err := app.workspaceOwned(ctx, workspace, access.UserID)
			return err == nil && owned
		}
		return false
	}
	if err != nil {
		return false
	}
	var exists bool
	err = app.pool.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM db3_go_notes WHERE owner_id=? AND id=?)",
		access.UserID, scope).Scan(&exists)
	return err == nil && exists
}

// conversationPublisher serializes a bounded observer buffer without tying execution to the receiver.
type conversationPublisher struct {
	mu     sync.Mutex
	hub    *websocket.Hub
	remote *websocket.Publisher
	queue  chan ai.ConversationUpdate
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
}

// newConversationPublisher retains the existing hub and starts work only when an update arrives.
func newConversationPublisher(hub *websocket.Hub) *conversationPublisher {
	ctx, cancel := context.WithCancel(context.Background())
	return &conversationPublisher{hub: hub, queue: make(chan ai.ConversationUpdate, 64), ctx: ctx, cancel: cancel}
}

// setRemote selects the existing authenticated receiver for a worker-only process.
func (publisher *conversationPublisher) setRemote(remote *websocket.Publisher) {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	publisher.remote = remote
}

// enqueue admits a frame without blocking model output. A saved-state hint takes precedence over a delta.
func (publisher *conversationPublisher) enqueue(update ai.ConversationUpdate) {
	publisher.mu.Lock()
	defer publisher.mu.Unlock()
	if publisher.ctx.Err() != nil {
		return
	}
	if len(publisher.queue) == cap(publisher.queue) {
		if update.Event["type"] == "text.delta" {
			return
		}
		<-publisher.queue
	}
	publisher.queue <- update
	if publisher.done == nil {
		publisher.done = make(chan struct{})
		go publisher.drain()
	}
}

// drain publishes in arrival order and releases the goroutine when the buffer is empty.
func (publisher *conversationPublisher) drain() {
	for {
		publisher.mu.Lock()
		if len(publisher.queue) == 0 || publisher.ctx.Err() != nil {
			for len(publisher.queue) != 0 {
				<-publisher.queue
			}
			close(publisher.done)
			publisher.done = nil
			publisher.mu.Unlock()
			return
		}
		update := <-publisher.queue
		remote := publisher.remote
		publisher.mu.Unlock()
		publisher.deliver(remote, update)
	}
}

// deliver only forwards transcript deltas to the conversation view.
func (publisher *conversationPublisher) deliver(remote *websocket.Publisher, update ai.ConversationUpdate) {
	for _, view := range []ai.ConversationView{ai.ConversationTranscript, ai.ConversationStatus} {
		if view == ai.ConversationStatus && update.Event["type"] == "text.delta" {
			return
		}
		update.View = view
		channel := "ai:conversation:" + update.ConversationID + ":" + string(view)
		ctx, cancel := context.WithTimeout(publisher.ctx, time.Second)
		if remote == nil {
			_, _ = publisher.hub.Publish(ctx, channel, "updates", update)
		} else {
			_ = remote.Publish(ctx, channel, "updates", update)
		}
		cancel()
	}
}

// close cancels pending delivery and waits for the owned drain before sockets or SQL close.
func (publisher *conversationPublisher) close(ctx context.Context) error {
	if publisher == nil {
		return nil
	}
	publisher.cancel()
	publisher.mu.Lock()
	done := publisher.done
	publisher.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
