package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"sync"
)

// ErrUnknownDriver identifies a declared disk whose factory has not been registered.
var ErrUnknownDriver = errors.New("storage driver is not registered")

// DiskFactory opens a named disk from its private declaration on first use.
// The application owns any resources it opens. Factories must not reenter
// lookups that depend on the same disk.
type DiskFactory func(name string, declaration json.RawMessage) (Disk, error)

// diskDeclaration owns the immutable settings and serializes opening for one identity.
type diskDeclaration struct {
	driver string
	config json.RawMessage
	open   sync.Mutex
}

// ConfigureDisks declares providers without opening them. Host definitions
// override app settings of the same name. Register factories for the drivers
// available to this executable before its first disk lookup.
func ConfigureDisks(defaultName string, configured, provided map[string]json.RawMessage) (*Disks, error) {
	if defaultName == "" {
		defaultName = "local"
	}
	definitions := make(map[string]json.RawMessage, len(configured)+len(provided))
	for name, config := range provided {
		definitions[name] = config
	}
	for name, config := range configured {
		if _, exists := definitions[name]; !exists {
			definitions[name] = config
		}
	}
	registry := &Disks{
		defaultName:  defaultName,
		declarations: make(map[string]*diskDeclaration, len(definitions)),
		local:        &diskDeclaration{driver: "local", config: json.RawMessage(`{"driver":"local","root":"storage/app"}`)},
		disks:        make(map[string]Disk),
	}
	for name, config := range definitions {
		driver, err := declarationDriver(config)
		if err != nil {
			return nil, err
		}
		registry.declarations[name] = &diskDeclaration{driver: driver, config: bytes.Clone(config)}
	}
	return registry, nil
}

// RegisterDriver installs or updates the factory for unopened disks of this driver.
func (registry *Disks) RegisterDriver(name string, factory DiskFactory) error {
	if factory == nil {
		return errors.New("storage requires a driver factory")
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.drivers == nil {
		registry.drivers = make(map[string]DiskFactory)
	}
	registry.drivers[name] = factory
	return nil
}

// Disk resolves an exact identity and remembers the first successful factory result.
func (registry *Disks) Disk(name string) (Disk, error) {
	if disk := registry.boundDisk(name); disk != nil {
		return disk, nil
	}
	declaration := registry.declaration(name)
	if declaration == nil {
		return nil, ErrUnknownDisk
	}
	declaration.open.Lock()
	defer declaration.open.Unlock()
	if disk := registry.boundDisk(name); disk != nil {
		return disk, nil
	}
	registry.mu.RLock()
	factory := registry.drivers[declaration.driver]
	registry.mu.RUnlock()
	if factory == nil {
		return nil, ErrUnknownDriver
	}
	disk, err := factory(name, bytes.Clone(declaration.config))
	if err != nil {
		return nil, err
	}
	if disk == nil {
		return nil, errors.New("storage driver returned no disk")
	}
	registry.bind(name, disk)
	return disk, nil
}

// SetDisk binds an instance for subsequent lookups. Existing handles remain
// usable and an overlapping first open finishes before this replacement.
func (registry *Disks) SetDisk(name string, disk Disk) error {
	if disk == nil {
		return errors.New("invalid storage disk binding")
	}
	if declaration := registry.declaration(name); declaration != nil {
		declaration.open.Lock()
		defer declaration.open.Unlock()
	}
	registry.bind(name, disk)
	return nil
}

// declaration resolves explicit configuration before the implicit local fallback.
func (registry *Disks) declaration(name string) *diskDeclaration {
	if declaration := registry.declarations[name]; declaration != nil {
		return declaration
	}
	if name == "local" {
		return registry.local
	}
	return nil
}

// boundDisk reads an opened provider without waiting for unrelated factories.
func (registry *Disks) boundDisk(name string) Disk {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.disks[name]
}

// bind publishes a ready provider while keeping lifecycle ownership with the host.
func (registry *Disks) bind(name string, disk Disk) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if registry.disks == nil {
		registry.disks = make(map[string]Disk)
	}
	registry.disks[name] = disk
}

// declarationDriver validates the shared config shape and leaves options to its factory.
func declarationDriver(raw json.RawMessage) (string, error) {
	var config map[string]json.RawMessage
	var driver *string
	if err := json.Unmarshal(raw, &config); err != nil ||
		json.Unmarshal(config["driver"], &driver) != nil || driver == nil {
		return "", errors.New("storage disk configuration must have a driver")
	}
	return *driver, nil
}
