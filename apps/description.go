package apps

import (
	"context"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/scheduler"
)

// ModelDescription identifies the feature model and the table it owns.
type ModelDescription struct {
	Name  string `json:"name"`
	Table string `json:"table"`
}

// RouteDescription reports the HTTP binding supplied by the host for this feature.
type RouteDescription struct {
	Method string `json:"method"`
	Path   string `json:"path"`
}

// PluginDescription is the portable public activation declaration.
type PluginDescription struct {
	Scope   string `json:"scope"`
	Default string `json:"default,omitempty"`
}

// DescriptionManifest exposes public release data independently of activation.
type DescriptionManifest struct {
	Manifest
	Plugin *PluginDescription `json:"plugin,omitempty"`
}

// ScheduleFrequency describes the cadence used by the shared queue scheduler.
type ScheduleFrequency struct {
	Type     string `json:"type"`
	Interval int    `json:"interval,omitempty"`
	Time     string `json:"time,omitempty"`
}

// ScheduleDescription exposes a recurrence and its durable job identity.
type ScheduleDescription struct {
	Owner     string            `json:"owner"`
	Name      string            `json:"name"`
	Kind      string            `json:"kind"`
	Frequency ScheduleFrequency `json:"frequency"`
	Timezone  string            `json:"timezone"`
	JobName   string            `json:"jobName"`
	Timing    string            `json:"timing"`
}

// Description combines browseable feature metadata with durable and process-local state.
type Description struct {
	Manifest         DescriptionManifest   `json:"manifest"`
	Registered       bool                  `json:"registered"`
	State            State                 `json:"state"`
	Ready            bool                  `json:"ready"`
	InstalledVersion *string               `json:"installedVersion"`
	ExpandingTo      string                `json:"expandingTo,omitempty"`
	Models           []ModelDescription    `json:"models"`
	Routes           []RouteDescription    `json:"routes"`
	Jobs             []string              `json:"jobs"`
	Schedules        []ScheduleDescription `json:"schedules"`
}

var modelName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.]*$`)
var modelTable = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
var routePath = regexp.MustCompile(`^/(?:[a-zA-Z0-9_:~-]+(?:/[a-zA-Z0-9_:~-]+)*)?$`)

// validateDescription checks detached model and route identities at catalogue compilation.
func validateDescription(models []ModelDescription, routes []RouteDescription) error {
	names := make(map[string]bool)
	for _, model := range models {
		if !modelName.MatchString(model.Name) || !modelTable.MatchString(model.Table) || names[model.Name] {
			return fmt.Errorf("invalid or duplicate app model %q", model.Name)
		}
		names[model.Name] = true
	}
	bindings := make(map[RouteDescription]bool)
	for _, route := range routes {
		switch route.Method {
		case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
		default:
			return fmt.Errorf("invalid app route method %q", route.Method)
		}
		if !routePath.MatchString(route.Path) || bindings[route] {
			return fmt.Errorf("invalid or duplicate app route %q", route.Path)
		}
		bindings[route] = true
	}
	return nil
}

// Describe inspects compiled and retained features without starting app resources.
func (manager *Manager) Describe(ctx context.Context) ([]Description, error) {
	return manager.describe(ctx, nil)
}

// Describe holds runtime admission and reports which services this process admitted.
func (runtime *Runtime) Describe(ctx context.Context) ([]Description, error) {
	release, err := runtime.Enter()
	if err != nil {
		return nil, err
	}
	defer release()
	return runtime.manager.describe(ctx, runtime.Active)
}

// describe reads the durable state and stored metadata together, then projects the compiled source.
func (manager *Manager) describe(ctx context.Context, ready func(string) bool) ([]Description, error) {
	installed, err := readInstallations(ctx, manager.pool)
	if err != nil {
		return nil, err
	}
	ids := make(map[string]bool, len(installed)+len(manager.definitions))
	for id := range installed {
		ids[id] = true
	}
	for id := range manager.definitions {
		ids[id] = true
	}
	result := make([]Description, 0, len(ids))
	for _, id := range slices.Sorted(maps.Keys(ids)) {
		receipt, present := installed[id]
		compiled, registered := manager.definitions[id]
		source := receipt
		if registered {
			source = compiled.record
		}
		item, err := describeRecord(source)
		if err != nil {
			return nil, fmt.Errorf("describe app %q: %w", id, err)
		}
		item.Registered = registered
		item.State = Available
		if present {
			item.State = receipt.State
			item.InstalledVersion = copyPointer(&receipt.Version)
			item.ExpandingTo = receipt.ExpandingTo
		}
		item.Ready = registered && ready != nil && ready(id)
		result = append(result, item)
	}
	return result, nil
}

// describeRecord converts one source or retained snapshot into the public wire shape.
func describeRecord(source record) (Description, error) {
	manifest := copyInstallation(source.Installation).Manifest
	item := Description{
		Manifest:  DescriptionManifest{Manifest: manifest},
		Models:    append([]ModelDescription{}, source.Models...),
		Routes:    append([]RouteDescription{}, source.Routes...),
		Jobs:      make([]string, 0, len(source.Jobs)),
		Schedules: make([]ScheduleDescription, 0, len(source.Bindings)),
	}
	if manifest.Plugin != nil {
		item.Manifest.Plugin = &PluginDescription{Scope: manifest.Plugin.Scope}
		if manifest.Plugin.DefaultOn {
			item.Manifest.Plugin.Default = "on"
		}
		item.Manifest.Manifest.Plugin = nil
	}
	for _, job := range source.Jobs {
		item.Jobs = append(item.Jobs, job.Name)
	}
	item.Jobs = slices.Compact(item.Jobs)
	for _, binding := range source.Bindings {
		schedule, err := describeSchedule(manifest.ID, binding)
		if err != nil {
			return Description{}, err
		}
		item.Schedules = append(item.Schedules, schedule)
	}
	return item, nil
}

// describeSchedule reads the stable timing field used by all supported retained releases.
func describeSchedule(owner string, binding scheduler.Contract) (ScheduleDescription, error) {
	item := ScheduleDescription{
		Owner: owner, Name: binding.Name, Kind: "job", Timezone: "UTC",
		JobName: binding.Job.Name, Timing: binding.Timing,
	}
	switch {
	case binding.Timing == "Hourly":
		item.Frequency.Type = "hourly"
	case binding.Timing == "Every minute":
		item.Frequency = ScheduleFrequency{Type: "minute", Interval: 1}
	case strings.HasPrefix(binding.Timing, "Every ") && strings.HasSuffix(binding.Timing, " minutes"):
		value := strings.TrimSuffix(strings.TrimPrefix(binding.Timing, "Every "), " minutes")
		minutes, err := strconv.Atoi(value)
		if err != nil || minutes < 2 || minutes > 30 || 60%minutes != 0 {
			return ScheduleDescription{}, fmt.Errorf("invalid timing for schedule %q", binding.Name)
		}
		item.Frequency = ScheduleFrequency{Type: "minute", Interval: minutes}
	case strings.HasPrefix(binding.Timing, "Daily at "):
		at, zone, ok := strings.Cut(strings.TrimPrefix(binding.Timing, "Daily at "), " ")
		if !ok || at == "" || zone == "" {
			return ScheduleDescription{}, fmt.Errorf("invalid timing for schedule %q", binding.Name)
		}
		item.Frequency = ScheduleFrequency{Type: "daily", Time: at}
		item.Timezone = zone
	default:
		return ScheduleDescription{}, fmt.Errorf("invalid timing for schedule %q", binding.Name)
	}
	return item, nil
}
