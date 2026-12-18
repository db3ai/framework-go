package apps

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/db3ai/framework-go/db/migrations"
)

var (
	// ErrManagementBusy means another change already owns the host's transition.
	ErrManagementBusy = errors.New("another app operation is running")
	// ErrInvalidAction means the operation is unavailable through online management.
	ErrInvalidAction = errors.New("unknown app action")
)

// Action selects one of the retained-data maintenance operations available online.
type Action string

const (
	InstallApp   Action = "install"
	EnableApp    Action = "enable"
	DisableApp   Action = "disable"
	UninstallApp Action = "uninstall"
)

// Generation owns one admitted runtime and the services its callers use.
type Generation[T any] struct {
	Runtime *Runtime
	Service T
	// Quiesce stops long-lived producers or sockets so already-admitted work can finish.
	Quiesce func(context.Context) error
	// Dispose releases host-owned resources after the runtime is drained and released.
	Dispose func(context.Context) error
}

// ManagedHost replaces an admitted service generation under one local admission gate.
// The caller supplies the operator authorization and uses Acquire for every managed entry point.
type ManagedHost[T any] struct {
	build      func(context.Context) (Generation[T], error)
	timeout    time.Duration
	mu         sync.Mutex
	current    *Generation[T]
	ready      bool
	stopping   bool
	changing   chan struct{}
	drained    chan struct{}
	operations int
}

// NewManagedHost binds a live generation and the normal startup path used to replace it.
func NewManagedHost[T any](initial Generation[T], build func(context.Context) (Generation[T], error), timeout time.Duration) (*ManagedHost[T], error) {
	if initial.Runtime == nil || build == nil || timeout <= 0 {
		return nil, errors.New("managed apps require an admitted generation, a startup function and a positive timeout")
	}
	return &ManagedHost[T]{build: build, timeout: timeout, current: &initial, ready: true}, nil
}

// Acquire leases the current generation. Release after the response or background operation ends.
func (host *ManagedHost[T]) Acquire() (value T, release func(), err error) {
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.stopping || host.changing != nil || !host.ready || host.current == nil {
		return value, nil, ErrRuntimeClosing
	}
	host.operations++
	return host.current.Service, sync.OnceFunc(host.leave), nil
}

// leave signals a transition when the last request using the old services finishes.
func (host *ManagedHost[T]) leave() {
	host.mu.Lock()
	defer host.mu.Unlock()
	host.operations--
	if host.operations == 0 && host.drained != nil {
		close(host.drained)
		host.drained = nil
	}
}

// Manage drains the only registered process, runs one authorized action and publishes a new generation.
// The admitted action finishes independently of the requesting client's connection.
func (host *ManagedHost[T]) Manage(ctx context.Context, action Action, id string) ([]Installation, error) {
	return changeApp(host, ctx, action, id, func(runtime *Runtime, ctx context.Context) ([]Installation, error) {
		return runtime.manager.List(ctx)
	})
}

// ManageDescription returns portable catalogue metadata from the admitted replacement.
func (host *ManagedHost[T]) ManageDescription(ctx context.Context, action Action, id string) ([]Description, error) {
	return changeApp(host, ctx, action, id, (*Runtime).Describe)
}

// changeApp keeps the response snapshot inside the same transition that publishes the new runtime.
func changeApp[T any, R any](host *ManagedHost[T], ctx context.Context, action Action, id string, describe func(*Runtime, context.Context) ([]R, error)) (result []R, err error) {
	if action != InstallApp && action != EnableApp && action != DisableApp && action != UninstallApp {
		return nil, ErrInvalidAction
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	current, err := host.begin()
	if err != nil {
		return nil, err
	}
	defer host.finish()
	if current == nil {
		return nil, ErrRuntimeClosing
	}
	manager := current.Runtime.manager
	if _, known := manager.definitions[id]; !known {
		return nil, fmt.Errorf("%w: %s", ErrUnknownApp, id)
	}

	transition, cancel := context.WithTimeout(context.WithoutCancel(ctx), host.timeout)
	defer cancel()
	releaseHandoff, err := current.Runtime.reserveHandoff(transition)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, releaseHandoff()) }()
	if err := host.retireRuntime(transition, current); err != nil {
		return nil, err
	}
	actionErr := manager.manage(transition, action, id)

	recovery, stop := context.WithTimeout(context.WithoutCancel(ctx), host.timeout)
	defer stop()
	if err := host.dispose(recovery, current); err != nil {
		return nil, errors.Join(actionErr, err)
	}
	replacement, err := host.rebuild(recovery)
	if err != nil {
		return nil, errors.Join(actionErr, err)
	}
	if actionErr != nil {
		return nil, actionErr
	}
	return describe(replacement, recovery)
}

// Resume retries retiring an incomplete generation and boots the durable installed state.
// It runs no installation action.
func (host *ManagedHost[T]) Resume(ctx context.Context) error {
	current, err := host.begin()
	if err != nil {
		return err
	}
	defer host.finish()
	host.mu.Lock()
	ready := host.ready
	host.mu.Unlock()
	if ready {
		return nil
	}
	if current != nil {
		if err := host.retireRuntime(ctx, current); err != nil {
			return err
		}
		if err := host.dispose(ctx, current); err != nil {
			return err
		}
	}
	_, err = host.rebuild(ctx)
	return err
}

// Close stops request admission and waits for an already-authorized transition before draining.
func (host *ManagedHost[T]) Close(ctx context.Context) error {
	for {
		host.mu.Lock()
		host.stopping = true
		if busy := host.changing; busy != nil {
			host.mu.Unlock()
			select {
			case <-busy:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		current := host.current
		host.changing = make(chan struct{})
		host.mu.Unlock()
		defer host.finish()
		if current == nil {
			return nil
		}
		if err := host.retireRuntime(ctx, current); err != nil {
			return err
		}
		return host.dispose(ctx, current)
	}
}

// begin atomically blocks new managed operations while retaining the old generation for draining.
func (host *ManagedHost[T]) begin() (*Generation[T], error) {
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.stopping {
		return nil, ErrRuntimeClosing
	}
	if host.changing != nil {
		return nil, ErrManagementBusy
	}
	host.changing = make(chan struct{})
	return host.current, nil
}

// finish notifies callers waiting to close the host after a transition.
func (host *ManagedHost[T]) finish() {
	host.mu.Lock()
	defer host.mu.Unlock()
	close(host.changing)
	host.changing = nil
}

// retireRuntime quiesces long-lived work and allows admitted requests to finish before closing runtime permits.
func (host *ManagedHost[T]) retireRuntime(ctx context.Context, current *Generation[T]) error {
	host.mu.Lock()
	host.ready = false
	host.mu.Unlock()
	if current.Quiesce != nil {
		if err := current.Quiesce(ctx); err != nil {
			return err
		}
	}
	host.mu.Lock()
	var drained <-chan struct{}
	if host.operations > 0 {
		if host.drained == nil {
			host.drained = make(chan struct{})
		}
		drained = host.drained
	}
	host.mu.Unlock()
	if drained != nil {
		select {
		case <-drained:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return current.Runtime.Close(ctx)
}

// dispose keeps a failed cleanup reachable for a later Resume or Close attempt.
func (host *ManagedHost[T]) dispose(ctx context.Context, current *Generation[T]) error {
	if current.Dispose != nil {
		if err := current.Dispose(ctx); err != nil {
			return err
		}
	}
	host.mu.Lock()
	host.current = nil
	host.mu.Unlock()
	return nil
}

// rebuild publishes only a completely admitted replacement.
func (host *ManagedHost[T]) rebuild(ctx context.Context) (*Runtime, error) {
	next, err := host.build(ctx)
	if err != nil {
		return nil, err
	}
	if next.Runtime == nil {
		return nil, errors.New("app startup did not produce a runtime")
	}
	host.mu.Lock()
	host.current, host.ready = &next, true
	host.mu.Unlock()
	return next.Runtime, nil
}

// manage uses the same checked and serialized maintenance operations as the offline console.
func (manager *Manager) manage(ctx context.Context, action Action, id string) error {
	switch action {
	case InstallApp:
		return manager.Install(ctx, id, migrations.Policy{})
	case EnableApp:
		return manager.Enable(ctx, id)
	case DisableApp:
		return manager.Disable(ctx, id)
	case UninstallApp:
		return manager.Uninstall(ctx, id)
	}
	return ErrInvalidAction
}
