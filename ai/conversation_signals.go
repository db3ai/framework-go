package ai

import "context"

// ConversationSignals connects committed store changes to an app-owned transport.
// Each callback should return promptly. Delivery can repeat or be missed, so
// receivers re-read the durable state after a signal or a reconnect.
type ConversationSignals struct {
	// Stopped signals that an active conversation writer was cancelled.
	Stopped func(context.Context)
	// QueueReady signals that a committed change may make the named queue runnable.
	QueueReady func(context.Context, string)
}

// ObserveSignals replaces the optional cross-host transport callbacks for this store.
func (store *ConversationStore) ObserveSignals(signals ConversationSignals) {
	store.signals.Store(&signals)
}
