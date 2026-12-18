package ai

import (
	"encoding/json"
	"errors"
)

// ErrHostedContinuationUnavailable means the accepted Responses account and model can no longer resume a saved tool batch.
var ErrHostedContinuationUnavailable = errors.New("AI hosted tool continuation requires its original provider account and model")

// hostedContinuation holds opaque provider output for an unfinished tool batch and the connection that owns it.
type hostedContinuation struct {
	Provider  string            `json:"provider"`
	Account   string            `json:"account"`
	Model     string            `json:"model"`
	Responses []json.RawMessage `json:"responses"`
}

// storedConversationMessage retains provider-private continuation separately from the public message contract.
type storedConversationMessage struct {
	Message
	HostedContinuation *hostedContinuation `json:"hostedContinuation,omitempty"`
}

// accepts binds the saved items to the same provider identity, endpoint, credential and effective model.
func (continuation *hostedContinuation) accepts(provider *ChatProvider, model string) bool {
	account, _ := compactionTarget(provider, model)
	return continuation.Provider == provider.name && continuation.Account == account && continuation.Model == model
}

// queuedMessage restores an active delivery's opaque outputs from its own saved tool checkpoint.
func (stored storedConversationMessage) queuedMessage() (Message, error) {
	message := stored.Message
	if continuation := stored.HostedContinuation; continuation != nil {
		if message.Role != "assistant" || len(message.Calls) == 0 || !message.hasHostedTools() ||
			continuation.Provider == "" || len(continuation.Account) != 64 || !validProviderModel(continuation.Model) ||
			len(continuation.Responses) == 0 {
			return Message{}, errors.New("saved AI hosted tool checkpoint is invalid")
		}
		message.hostedContinuation = continuation
		message.responses = continuation.Responses
	}
	return message, nil
}

// hostedCheckpoint checks that the active delivery's completed hosted-tool batches share one provider identity.
func hostedCheckpoint(items []Message) (*hostedContinuation, error) {
	var saved *hostedContinuation
	for _, item := range items {
		next := item.hostedContinuation
		if next == nil {
			continue
		}
		if saved != nil && (saved.Provider != next.Provider || saved.Account != next.Account || saved.Model != next.Model) {
			return nil, ErrHostedContinuationUnavailable
		}
		saved = next
	}
	return saved, nil
}

// pinHostedCheckpoint selects the admitted Responses route before the worker begins recovering application tools.
func pinHostedCheckpoint(provider Provider, model string, saved *hostedContinuation) error {
	switch current := provider.(type) {
	case recordedProvider:
		return pinHostedCheckpoint(current.Provider, model, saved)
	case streamProvider:
		return pinHostedCheckpoint(current.Provider, model, saved)
	case *ChatProvider:
		if saved.accepts(current, model) {
			return nil
		}
	case *providerRun:
		if current.selected != nil {
			if saved.accepts(current.selected.Connection, current.selected.Model) {
				return nil
			}
			break
		}
		for _, route := range current.chain.selectRoutes(nil, model, true, false) {
			if saved.accepts(route.Connection, route.Model) {
				current.selected = &route
				return nil
			}
		}
	}
	return ErrHostedContinuationUnavailable
}
