// Package serialization encodes registered constructor state for durable work.
package serialization

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"

	"github.com/db3ai/framework-go/db"
)

const (
	// Format identifies an envelope carrying registered constructor state.
	Format = "platform.serialized-object"
	// Version identifies the current interpretation of the state and its references.
	Version       = 1
	referenceKey  = "$platform"
	referenceType = "active-record"
)

// Envelope is the portable wire format returned by Serialize.
type Envelope struct {
	Format  string `json:"format"`
	Version int    `json:"version"`
	Name    string `json:"name"`
	State   any    `json:"state"`
}

// Error identifies the failed operation and state path without including submitted values.
type Error struct {
	Operation string
	Code      string
	Path      string
	cause     error
}

// Error renders a bounded diagnostic suitable for a failure receipt.
func (failure *Error) Error() string {
	return failure.Operation + " " + failure.Code + " at " + failure.Path
}

// Unwrap returns the original constructor or database error for trusted diagnostics.
func (failure *Error) Unwrap() error { return failure.cause }

// Serializer is one application's reusable constructor-state service.
// Its zero value provides an empty registry.
type Serializer struct {
	Registry Registry
}

// Serialize exports registered constructor state once and copies it into a bounded JSON envelope.
func (serializer *Serializer) Serialize(value Serializable) (Envelope, error) {
	kind := reflect.TypeOf(value)
	name := serializer.Registry.rootName(kind)
	if name == "" || absentRoot(value) {
		return Envelope{}, newError("serialize", "unregistered_class", "$", nil)
	}
	state, err := value.ConstructorState()
	if err != nil {
		return Envelope{}, newError("serialize", "invalid_value", "$.state", err)
	}
	walker := traversal{
		registry: &serializer.Registry, operation: "serialize",
		ancestors: make(map[container]bool),
	}
	state, err = walker.state(state, "$.state", 0)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{Format: Format, Version: Version, Name: name, State: state}, nil
}

// Deserialize checks the complete JSON envelope before reading current records and calling its constructor.
// A pool admits up to eight distinct reads. Other connections retain serial reads.
// A caller may pass nil for a payload with no model references.
func (serializer *Serializer) Deserialize(ctx context.Context, wire []byte, conn db.Connection) (Serializable, error) {
	return serializer.deserialize(ctx, wire, conn, "")
}

// DeserializeNamed requires the caller's trusted root name before loading records or invoking its constructor.
func (serializer *Serializer) DeserializeNamed(ctx context.Context, name string, wire []byte, conn db.Connection) (Serializable, error) {
	if name == "" {
		return nil, newError("deserialize", "invalid_payload", "$.name", nil)
	}
	return serializer.deserialize(ctx, wire, conn, name)
}

// deserialize validates one JSON envelope against the registry and optional expected identity.
func (serializer *Serializer) deserialize(ctx context.Context, wire []byte, conn db.Connection, expected string) (Serializable, error) {
	const operation = "deserialize"
	var envelope wireEnvelope
	if err := json.Unmarshal(wire, &envelope); err != nil {
		return nil, newError(operation, "invalid_payload", "$", err)
	}
	if !hasKeys(envelope, "format", "version", "name", "state") {
		return nil, newError(operation, "invalid_payload", "$", nil)
	}
	if envelope["format"] != Format {
		return nil, newError(operation, "invalid_payload", "$.format", nil)
	}
	if version, ok := envelope["version"].(json.Number); !ok || !isVersion(version) {
		return nil, newError(operation, "unsupported_version", "$.version", nil)
	}
	name, ok := envelope["name"].(string)
	if !ok || (expected != "" && name != expected) {
		return nil, newError(operation, "invalid_payload", "$.name", nil)
	}
	root, ok := serializer.Registry.root(name)
	if !ok {
		return nil, newError(operation, "unregistered_class", "$.name", nil)
	}
	walker := traversal{registry: &serializer.Registry, operation: operation}
	state, err := walker.state(envelope["state"], "$.state", 0)
	if err != nil {
		return nil, err
	}
	records, err := walker.lookups.read(ctx, conn)
	if err != nil {
		return nil, err
	}
	result, err := root.construct(restoreRecords(state, records))
	if err != nil || absentRoot(result) {
		return nil, newError(operation, "class_construction_failed", "$", err)
	}
	return result, nil
}

// absentRoot recognizes nil interfaces and typed nil roots.
func absentRoot(root Serializable) bool {
	if root == nil {
		return true
	}
	value := reflect.ValueOf(root)
	switch value.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return value.IsNil()
	default:
		return false
	}
}

// isVersion compares JSON numbers with the version value used by the TypeScript reader.
func isVersion(version json.Number) bool {
	value, err := version.Float64()
	return err == nil && value == Version
}

// hasKeys checks the full member set of an envelope or reference.
func hasKeys(object map[string]any, expected ...string) bool {
	if len(object) != len(expected) {
		return false
	}
	for _, key := range expected {
		if _, present := object[key]; !present {
			return false
		}
	}
	return true
}

// newError bounds diagnostic paths while retaining an optional private cause.
func newError(operation, code, path string, cause error) *Error {
	path = strings.Map(func(character rune) rune {
		if character < 32 || character == 127 {
			return ' '
		}
		return character
	}, boundedPath(path))
	return &Error{Operation: operation, Code: code, Path: path, cause: cause}
}
