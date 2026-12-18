package apps

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
)

// ErrNavigationHidden is a provider's explicit decision to omit the app for this viewer.
var ErrNavigationHidden = errors.New("app navigation hidden")

// ErrNavigationActor means the host has not supplied an authenticated actor.
var ErrNavigationActor = errors.New("app navigation requires an authenticated actor")

const maxNavigationCount = 1<<53 - 1

var menuPath = regexp.MustCompile(`^(?:[a-z0-9-]+(?:/[a-z0-9-]+)*)?$`)

// NavigationBadge is a plain-text count and accessible label.
type NavigationBadge struct {
	Count int64  `json:"count"`
	Label string `json:"label"`
}

// AppMenuItem describes a local view and its optional plain-text annotations.
type AppMenuItem struct {
	ID          string           `json:"id"`
	Label       string           `json:"label"`
	Path        string           `json:"path"`
	Description *string          `json:"description,omitempty"`
	Badge       *NavigationBadge `json:"badge,omitempty"`
}

// Navigation contains the display data one feature contributes for a viewer.
type Navigation struct {
	Items       []AppMenuItem    `json:"items"`
	Description *string          `json:"description,omitempty"`
	Badge       *NavigationBadge `json:"badge,omitempty"`
}

// NavigationContext carries identities trusted by the host for this individual call.
type NavigationContext struct {
	ActorID  string
	Scope    PluginScope
	Database *sql.DB
	Service  any
}

// NavigationProvider supplies live display data. A nil result uses declared links.
// Return ErrNavigationHidden to omit the app. Other errors mark its navigation unavailable.
type NavigationProvider func(context.Context, NavigationContext) (*Navigation, error)

// AppNavigation binds contributed display fields to identity owned by the registry.
type AppNavigation struct {
	Navigation
	AppID string  `json:"appId"`
	Name  string  `json:"name"`
	Icon  *string `json:"icon,omitempty"`
}

// NavigationResult contains one viewer's links and the apps whose providers failed.
type NavigationResult struct {
	Apps        []AppNavigation `json:"apps"`
	Unavailable []string        `json:"unavailable"`
}

// Navigation collects display data from global apps admitted by the current runtime.
func (runtime *Runtime) Navigation(ctx context.Context, actorID string) (NavigationResult, error) {
	return runtime.navigation(ctx, actorID, PluginScope{}, nil)
}

// Navigation collects display data at a host-authorized scope, including active scoped plugins.
func (service *Plugins) Navigation(ctx context.Context, actorID string, scope PluginScope) (NavigationResult, error) {
	return service.runtime.navigation(ctx, actorID, scope, service)
}

// navigation holds admission through all callbacks and returns them in catalogue order.
func (runtime *Runtime) navigation(ctx context.Context, actorID string, scope PluginScope, plugins *Plugins) (NavigationResult, error) {
	result := NavigationResult{Apps: []AppNavigation{}, Unavailable: []string{}}
	if strings.TrimSpace(actorID) == "" {
		return result, ErrNavigationActor
	}
	release, err := runtime.Enter()
	if err != nil {
		return result, err
	}
	defer release()
	active := make(map[string]bool)
	if plugins != nil {
		states, err := plugins.List(ctx, scope)
		if err != nil {
			return result, err
		}
		for _, state := range states {
			active[state.AppID] = state.Active
		}
	}
	type contribution struct {
		id    string
		value *AppNavigation
		err   error
	}
	entries := make([]contribution, len(runtime.manager.order))
	var work sync.WaitGroup
	for index, id := range runtime.manager.order {
		feature := runtime.manager.definitions[id]
		if !runtime.Active(id) || feature.Plugin != nil && !active[id] {
			continue
		}
		work.Go(func() {
			handle, _ := runtime.Service(id)
			viewer := NavigationContext{ActorID: actorID, Scope: scope, Database: runtime.manager.pool, Service: handle}
			value, err := feature.navigationFor(ctx, viewer)
			entries[index] = contribution{id: id, value: value, err: err}
		})
	}
	work.Wait()
	for _, entry := range entries {
		if entry.err != nil && !errors.Is(entry.err, ErrNavigationHidden) {
			slog.WarnContext(ctx, "App navigation provider failed", "appId", entry.id, "error", entry.err)
			result.Unavailable = append(result.Unavailable, entry.id)
		}
		if entry.value != nil {
			result.Apps = append(result.Apps, *entry.value)
		}
	}
	return result, nil
}

// navigationFor uses declared links by default and validates executable contributions separately.
func (feature definition) navigationFor(ctx context.Context, viewer NavigationContext) (value *AppNavigation, err error) {
	defer func() {
		if recover() != nil {
			value, err = nil, errors.New("app navigation provider panicked")
		}
	}()
	var navigation *Navigation
	if feature.navigation != nil {
		navigation, err = feature.navigation(ctx, viewer)
		if err != nil {
			return nil, err
		}
	}
	if navigation == nil {
		navigation = &Navigation{Items: feature.Navigation}
	} else if err := navigation.validate(); err != nil {
		return nil, err
	}
	return &AppNavigation{
		Navigation: navigation.copy(), AppID: feature.ID, Name: feature.Name, Icon: copyPointer(feature.Icon),
	}, nil
}

// validate checks the display contract before publishing a provider's navigation.
func (value Navigation) validate() error {
	if !validBadge(value.Badge) {
		return errors.New("invalid app navigation badge")
	}
	ids := make(map[string]bool, len(value.Items))
	for _, item := range value.Items {
		if strings.TrimSpace(item.ID) == "" || strings.TrimSpace(item.Label) == "" ||
			ids[item.ID] || !menuPath.MatchString(item.Path) || !validBadge(item.Badge) {
			return fmt.Errorf("invalid or duplicate app navigation item %q", item.ID)
		}
		ids[item.ID] = true
	}
	return nil
}

// validBadge accepts counts that can be represented exactly by browser clients.
func validBadge(badge *NavigationBadge) bool {
	return badge == nil || badge.Count >= 0 && badge.Count <= maxNavigationCount && strings.TrimSpace(badge.Label) != ""
}

// copy detaches pointers and slices from the provider and the compiled definition.
func (value Navigation) copy() Navigation {
	result := Navigation{Items: make([]AppMenuItem, 0, len(value.Items)), Description: copyPointer(value.Description), Badge: copyPointer(value.Badge)}
	for _, item := range value.Items {
		item.Description = copyPointer(item.Description)
		item.Badge = copyPointer(item.Badge)
		result.Items = append(result.Items, item)
	}
	return result
}

// copyPointer detaches an optional display field from stored metadata.
func copyPointer[T any](value *T) *T {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}
