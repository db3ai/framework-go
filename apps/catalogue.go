// Package apps manages compiled feature apps and their durable installation state.
package apps

import (
	"cmp"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/apps/browser"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/scheduler"
)

// Manifest identifies a compiled feature and the exact API generations it consumes.
type Manifest struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Description string            `json:"description,omitempty"`
	Contract    string            `json:"contract,omitempty"`
	Version     string            `json:"version"`
	APIVersion  uint32            `json:"apiVersion"`
	Icon        *string           `json:"icon,omitempty"`
	Navigation  []AppMenuItem     `json:"navigation,omitempty"`
	Requires    map[string]uint32 `json:"requires,omitempty"`
	Optional    map[string]uint32 `json:"optional,omitempty"`
	// Plugin adds an independent availability switch at an application-defined scope.
	Plugin *PluginSpec `json:"plugin,omitempty"`
}

// Definition declares the SQL assets and job payload versions the feature owns.
// The host mounts only features admitted by the runtime.
type Definition struct {
	Manifest
	source     *PackageSource
	Migrations []migrations.Set
	// ModelMigrations contributes reviewed migrations for an editable feature.
	ModelMigrations *ModelMigrations
	// Client links a compiled browser bundle to the admitted feature.
	Client *browser.Bundle
	// Navigation supplies viewer-specific links and status while the runtime is admitted.
	Navigation NavigationProvider
	// Models and Routes document the feature's model and HTTP bindings.
	Models    []ModelDescription
	Routes    []RouteDescription
	Jobs      []queue.JobType
	Schedules []scheduler.Definition
	// JobHandlers binds installed job declarations to application-owned executable callbacks.
	JobHandlers map[queue.JobType]JobHandler
	// RecordedJobs prepares retained runs for the selected versioned job declarations.
	RecordedJobs map[queue.JobType]queue.RecordedJobFactory
	// AfterInstall performs retry-safe setup after migration checks and before enablement.
	AfterInstall MaintenanceHook
	// BeforeUninstall can refuse removal after the framework has checked for outstanding work.
	BeforeUninstall MaintenanceHook
	// Start prepares this app's resources in an admitted process.
	Start StartHook
	// PluginHooks contribute preflight and change effects for scoped activation.
	PluginHooks PluginHooks
}

// PackageSource binds the linked definition to the identity read from its selected module.
type PackageSource struct {
	Module     string
	ID         string
	Version    string
	APIVersion uint32
	// Client contains the package's reviewed and linked browser resources.
	Client *browser.Bundle
}

// FromPackage attaches the metadata discovered before the module's app code was linked.
func FromPackage(app Definition, source PackageSource) Definition {
	app.source = &source
	app.Client = source.Client
	return app
}

// Manager binds an immutable catalogue to the host's bounded MariaDB pool.
type Manager struct {
	pool        *sql.DB
	definitions map[string]definition
	order       []string
}

type definition struct {
	record
	migrations      []migrations.Set
	afterInstall    MaintenanceHook
	beforeUninstall MaintenanceHook
	start           StartHook
	pluginHooks     PluginHooks
	client          *browser.Bundle
	navigation      NavigationProvider
	schedules       []scheduler.Definition
	jobHandlers     map[queue.JobType]JobHandler
	recordedJobs    map[queue.JobType]queue.RecordedJobFactory
}

var appPath = regexp.MustCompile(`^[a-z][a-z0-9_-]*(/[a-z][a-z0-9_-]*)*$`)

// New validates catalogue ownership and dependency order without opening connections.
func New(pool *sql.DB, definitions ...Definition) (*Manager, error) {
	if pool == nil {
		return nil, errors.New("apps require a database pool")
	}
	manager := &Manager{pool: pool, definitions: make(map[string]definition, len(definitions))}
	reserved := make(map[string]string)
	for _, declared := range definitions {
		compiled, err := normalize(declared)
		if err != nil {
			return nil, err
		}
		id := compiled.Manifest.ID
		if _, present := manager.definitions[id]; present {
			return nil, fmt.Errorf("duplicate app %q", id)
		}
		if err := reserveOwnership(reserved, compiled.record); err != nil {
			return nil, err
		}
		manager.definitions[id] = compiled
	}
	if err := validatePluginDependencies(manager.definitions); err != nil {
		return nil, err
	}
	var err error
	manager.order, err = dependencyOrder(manager.definitions)
	if err != nil {
		return nil, err
	}
	return manager, nil
}

// normalize validates a definition and freezes the public data captured by each installation.
func normalize(declared Definition) (definition, error) {
	manifest := declared.Manifest
	if err := validateManifest(manifest); err != nil {
		return definition{}, err
	}
	if declared.ModelMigrations != nil {
		source, err := declared.modelMigrationSource(".")
		if err != nil {
			return definition{}, err
		}
		set, err := source.ReleaseAssets(declared.ModelMigrations.Assets, declared.ModelMigrations.Snapshot)
		if err != nil {
			return definition{}, fmt.Errorf("app %q: %w", manifest.ID, err)
		}
		declared.Migrations = append(slices.Clone(declared.Migrations), set)
	}
	if err := validateDescription(declared.Models, declared.Routes); err != nil {
		return definition{}, fmt.Errorf("app %q: %w", manifest.ID, err)
	}
	if source := declared.source; source != nil &&
		(source.Module == "" || manifest.ID != source.ID || manifest.Version != source.Version || manifest.APIVersion != source.APIVersion) {
		return definition{}, fmt.Errorf("compiled app %q disagrees with package metadata for %q; regenerate the app catalogue", manifest.ID, source.Module)
	}
	jobs := slices.Clone(declared.Jobs)
	slices.SortFunc(jobs, func(left, right queue.JobType) int {
		if order := cmp.Compare(left.Name, right.Name); order != 0 {
			return order
		}
		return cmp.Compare(left.Version, right.Version)
	})
	jobNames := make([]string, 0, len(jobs))
	for index, job := range jobs {
		if !job.Valid() || index > 0 && job == jobs[index-1] {
			return definition{}, fmt.Errorf("app %q has an invalid or duplicate job contract", manifest.ID)
		}
		jobNames = append(jobNames, job.Name)
	}
	for job, factory := range declared.RecordedJobs {
		if !slices.Contains(jobs, job) || factory == nil {
			return definition{}, fmt.Errorf("app %q has a recorded factory without a matching job declaration", manifest.ID)
		}
	}
	for job, handler := range declared.JobHandlers {
		if !slices.Contains(jobs, job) || handler.Run == nil && handler.RunRecorded == nil {
			return definition{}, fmt.Errorf("app %q has a handler without a matching job declaration and callback", manifest.ID)
		}
		if declared.RecordedJobs[job] != nil && handler.RunRecorded == nil {
			return definition{}, fmt.Errorf("app %q job %q requires a recorded job handler", manifest.ID, job.Name)
		}
	}
	bindings := make([]scheduler.Contract, 0, len(declared.Schedules))
	names := make([]string, 0, len(declared.Schedules))
	schedules := make([]scheduler.Definition, 0, len(declared.Schedules))
	for _, authored := range declared.Schedules {
		binding, err := authored.Contract()
		if err != nil {
			return definition{}, fmt.Errorf("app %q: %w", manifest.ID, err)
		}
		if !slices.Contains(jobs, binding.Job) || slices.Contains(names, binding.Name) {
			return definition{}, fmt.Errorf("app %q has an undeclared or duplicate schedule %q", manifest.ID, binding.Name)
		}
		bindings = append(bindings, binding)
		names = append(names, binding.Name)
		authored.Payload = slices.Clone(authored.Payload)
		schedules = append(schedules, authored)
	}
	slices.SortFunc(bindings, func(left, right scheduler.Contract) int { return cmp.Compare(left.Name, right.Name) })
	slices.Sort(names)
	owners := make([]string, 0, len(declared.Migrations))
	var steps []migrations.Step
	for _, migrations := range declared.Migrations {
		if migrations.Owner() == "" || slices.Contains(owners, migrations.Owner()) {
			return definition{}, fmt.Errorf("app %q has a missing or duplicate migration owner", manifest.ID)
		}
		owners = append(owners, migrations.Owner())
		steps = append(steps, migrations.Steps()...)
	}
	manifest.Requires = maps.Clone(manifest.Requires)
	manifest.Optional = maps.Clone(manifest.Optional)
	manifest.Plugin = clonePlugin(manifest.Plugin)
	manifest.Icon = copyPointer(manifest.Icon)
	if manifest.Navigation == nil && declared.Client != nil {
		for _, item := range declared.Client.Navigation() {
			manifest.Navigation = append(manifest.Navigation, AppMenuItem{ID: item.ID, Label: item.Label, Path: item.Path})
		}
	}
	if manifest.Navigation != nil {
		manifest.Navigation = (Navigation{Items: manifest.Navigation}).copy().Items
	}
	if hooks := declared.PluginHooks; manifest.Plugin == nil && (hooks.Activating != nil || hooks.Activated != nil || hooks.Deactivated != nil) {
		return definition{}, fmt.Errorf("app %q needs a plugin declaration to register activation hooks", manifest.ID)
	}
	return definition{
		record: record{
			Installation: Installation{Manifest: manifest, State: Available, Jobs: jobs},
			Models:       slices.Clone(declared.Models), Routes: slices.Clone(declared.Routes),
			MigrationOwners: owners, MigrationAssets: steps, OwnedJobs: slices.Compact(jobNames),
			Bindings: bindings, OwnedSchedules: names,
		},
		migrations:      slices.Clone(declared.Migrations),
		afterInstall:    declared.AfterInstall,
		beforeUninstall: declared.BeforeUninstall,
		start:           declared.Start,
		pluginHooks:     declared.PluginHooks,
		client:          declared.Client,
		navigation:      declared.Navigation,
		schedules:       schedules,
		jobHandlers:     maps.Clone(declared.JobHandlers),
		recordedJobs:    maps.Clone(declared.RecordedJobs),
	}, nil
}

// validateManifest accepts canonical release and namespace identities and unambiguous dependencies.
func validateManifest(manifest Manifest) error {
	if !validPath(manifest.ID) || strings.TrimSpace(manifest.Name) == "" || manifest.APIVersion == 0 {
		return fmt.Errorf("app %q requires a canonical path, name and positive API generation", manifest.ID)
	}
	if _, err := release(manifest.Version); err != nil {
		return fmt.Errorf("app %q: %w", manifest.ID, err)
	}
	if manifest.Contract != "" && (!fs.ValidPath(manifest.Contract) || manifest.Contract == "." || strings.ContainsAny(manifest.Contract, ":\\\x00")) {
		return fmt.Errorf("app %q needs a relative contract path", manifest.ID)
	}
	if err := (Navigation{Items: manifest.Navigation}).validate(); err != nil {
		return fmt.Errorf("app %q: %w", manifest.ID, err)
	}
	if manifest.Plugin != nil && !scopeType.MatchString(manifest.Plugin.Scope) {
		return fmt.Errorf("app %q has an invalid plugin scope type", manifest.ID)
	}
	for _, dependencies := range []map[string]uint32{manifest.Requires, manifest.Optional} {
		for id, generation := range dependencies {
			if id == manifest.ID || !validPath(id) || generation == 0 {
				return fmt.Errorf("app %q has an invalid dependency %q", manifest.ID, id)
			}
		}
	}
	for id := range manifest.Optional {
		if _, required := manifest.Requires[id]; required {
			return fmt.Errorf("app %q declares %q as both required and optional", manifest.ID, id)
		}
	}
	return nil
}

// validPath enforces the same bounded scope supported by app and migration ledgers.
func validPath(id string) bool { return len(id) <= 128 && appPath.MatchString(id) }

// release parses a canonical major.minor.patch version without coercing malformed segments.
func release(value string) ([3]uint64, error) {
	var version [3]uint64
	parts := strings.Split(value, ".")
	if len(parts) != len(version) {
		return version, errors.New("release version must be major.minor.patch")
	}
	for index, part := range parts {
		number, err := strconv.ParseUint(part, 10, 64)
		if err != nil || strconv.FormatUint(number, 10) != part {
			return version, errors.New("release version must be major.minor.patch")
		}
		version[index] = number
	}
	return version, nil
}

// parent returns the implicit dependency of a nested feature.
func parent(id string) string {
	if index := strings.LastIndexByte(id, '/'); index >= 0 {
		return id[:index]
	}
	return ""
}

// dependencyOrder sorts the catalogue after checking all compiled dependency edges for cycles.
func dependencyOrder(definitions map[string]definition) ([]string, error) {
	visited := make(map[string]bool)
	active := make(map[string]bool)
	order := make([]string, 0, len(definitions))
	var visit func(id string) error
	// Visits a compiled dependency before the app that uses it.
	visit = func(id string) error {
		if active[id] {
			return fmt.Errorf("app dependency cycle reaches %q", id)
		}
		app, exists := definitions[id]
		if visited[id] || !exists {
			return nil
		}
		active[id] = true
		edges := slices.Collect(maps.Keys(app.Manifest.Requires))
		edges = append(edges, slices.Collect(maps.Keys(app.Manifest.Optional))...)
		if id := parent(id); id != "" {
			edges = append(edges, id)
		}
		slices.Sort(edges)
		for _, dependency := range edges {
			if err := visit(dependency); err != nil {
				return err
			}
		}
		delete(active, id)
		visited[id] = true
		order = append(order, id)
		return nil
	}
	for _, id := range slices.Sorted(maps.Keys(definitions)) {
		if err := visit(id); err != nil {
			return nil, err
		}
	}
	return order, nil
}
