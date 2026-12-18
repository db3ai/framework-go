package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/serialization"
)

// ErrQueuedAgentState terminates a delivery whose constructor is invalid for its admitted scope.
var ErrQueuedAgentState = errors.New("invalid queued agent constructor state")

// QueuedAgentBinding carries the authenticated identities persisted by admission.
type QueuedAgentBinding struct {
	Scope          ConversationScope
	ConversationID string
}

// QueuedAgentState exports a registered constructor state and binds the restored
// agent to the admitted identity. Resolve must check current application access.
type QueuedAgentState interface {
	serialization.Serializable
	Resolve(context.Context, QueuedAgentBinding) (Agent, error)
}

// QueuedAgentRegistry owns the constructor and model allowlist for serialized runs.
// Register the same stable names in the producer and worker before use.
type QueuedAgentRegistry struct {
	serializer serialization.Serializer
}

// RegisterQueuedAgent installs one concrete Go state type and its constructor.
func RegisterQueuedAgent[T QueuedAgentState](registry *QueuedAgentRegistry, name string, constructor func(any) (T, error)) error {
	return serialization.Register(&registry.serializer.Registry, name, constructor)
}

// RegisterModel registers a canonical model that a queued constructor can reference.
func (registry *QueuedAgentRegistry) RegisterModel(name string, model *db.Model) error {
	return registry.serializer.Registry.RegisterModel(name, model)
}

// registered reports whether a service can reconstruct a serialized agent of this name.
func (registry *QueuedAgentRegistry) registered(name string) bool {
	return registry != nil && registry.serializer.Registry.HasRoot(name)
}

// prepare serializes the exact registered root before admitting a request or message.
func (registry *QueuedAgentRegistry) prepare(name string, instance QueuedAgentState) ([]byte, error) {
	if !registry.registered(name) {
		return nil, ErrQueuedAgentState
	}
	envelope, err := registry.serializer.Serialize(instance)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrQueuedAgentState, err)
	}
	if envelope.Name != name {
		return nil, ErrQueuedAgentState
	}
	return json.Marshal(envelope)
}

// resolve reconstructs only the admitted agent, then asks it to bind current application policy.
func (registry *QueuedAgentRegistry) resolve(ctx context.Context, binding QueuedAgentBinding, wire []byte, conn db.Connection) (Agent, error) {
	if !registry.registered(binding.Scope.Agent) {
		return Agent{}, ErrQueuedAgentState
	}
	state, err := registry.serializer.DeserializeNamed(ctx, binding.Scope.Agent, wire, conn)
	if err != nil {
		var failure *serialization.Error
		if errors.As(err, &failure) && failure.Code == "active_record_restore_failed" {
			return Agent{}, err
		}
		return Agent{}, fmt.Errorf("%w: %w", ErrQueuedAgentState, err)
	}
	return state.(QueuedAgentState).Resolve(ctx, binding)
}
