package serialization

import (
	"errors"
	"reflect"
	"regexp"
	"sync"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/ecmascript"
)

var stableName = regexp.MustCompile(`^[A-Za-z0-9@._:/-]{1,200}$`)

// Serializable exports the complete state needed by its registered constructor.
// State uses JSON values and explicit *db.Record references.
type Serializable interface {
	ConstructorState() (any, error)
}

type rootType struct {
	kind      reflect.Type
	construct func(any) (Serializable, error)
}

// Registry holds the constructor and model allowlist for one application.
// Its zero value is ready to use. Register the same entries in all process roles.
type Registry struct {
	mu         sync.RWMutex
	roots      map[string]rootType
	types      map[reflect.Type]string
	models     map[string]*db.Model
	modelNames map[*db.Model]string
}

// Register associates one exact Go type and constructor with a stable wire name.
// Declaration names trim ECMAScript whitespace. Repeated pairs retain the first constructor.
func Register[T Serializable](registry *Registry, name string, construct func(any) (T, error)) error {
	name = ecmascript.TrimSpace(name)
	kind := reflect.TypeFor[T]()
	if !stableName.MatchString(name) || construct == nil || kind.Kind() == reflect.Interface {
		return errors.New("serialization registration requires a stable name and a concrete constructor")
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if existing, ok := registry.roots[name]; ok {
		if existing.kind == kind {
			return nil
		}
		return errors.New("serialization root name is already registered")
	}
	if _, ok := registry.types[kind]; ok {
		return errors.New("serialization root type is already registered")
	}
	if registry.roots == nil {
		registry.roots = make(map[string]rootType)
		registry.types = make(map[reflect.Type]string)
	}
	registry.roots[name] = rootType{kind: kind, construct: func(state any) (Serializable, error) {
		return construct(state)
	}}
	registry.types[kind] = name
	return nil
}

// RegisterModel assigns a durable model name after trimming ECMAScript whitespace.
func (registry *Registry) RegisterModel(name string, model *db.Model) error {
	name = ecmascript.TrimSpace(name)
	if !stableName.MatchString(name) || model == nil {
		return errors.New("serialization model registration requires a stable name and a model")
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if existing := registry.models[name]; existing != nil {
		if existing == model {
			return nil
		}
		return errors.New("serialization model name is already registered")
	}
	if _, ok := registry.modelNames[model]; ok {
		return errors.New("serialization model is already registered")
	}
	if registry.models == nil {
		registry.models = make(map[string]*db.Model)
		registry.modelNames = make(map[*db.Model]string)
	}
	registry.models[name] = model
	registry.modelNames[model] = name
	return nil
}

// rootName resolves a concrete runtime type to its recorded wire identity.
func (registry *Registry) rootName(kind reflect.Type) string {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.types[kind]
}

// root resolves a wire name to the one constructor authorized to rebuild it.
func (registry *Registry) root(name string) (rootType, bool) {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	root, found := registry.roots[name]
	return root, found
}

// HasRoot reports whether a stable constructor name is registered.
func (registry *Registry) HasRoot(name string) bool {
	_, found := registry.root(name)
	return found
}

// modelName resolves a specific model definition without using its SQL table name.
func (registry *Registry) modelName(model *db.Model) string {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.modelNames[model]
}

// model resolves a wire reference through the application's explicit allowlist.
func (registry *Registry) model(name string) *db.Model {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.models[name]
}
