package storage

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"unicode/utf16"
)

// DiskDescription is the operator-visible identity of a declared or registered disk.
type DiskDescription struct {
	Name    string  `json:"name"`
	Driver  *string `json:"driver"`
	Default bool    `json:"default"`
}

// ProvidedDisks validates Cloud's DB3_STORAGE_DISKS value without opening a provider.
// It retains the individual declarations for the host to pass to its disk adapters.
func ProvidedDisks(encoded string) (map[string]json.RawMessage, error) {
	disks := make(map[string]json.RawMessage)
	if encoded == "" {
		return disks, nil
	}
	if !json.Valid([]byte(encoded)) {
		return nil, errors.New("DB3_STORAGE_DISKS is not valid JSON")
	}
	if err := json.Unmarshal([]byte(encoded), &disks); err != nil || disks == nil {
		return nil, errors.New("DB3_STORAGE_DISKS must map disk names to disk config with a driver")
	}
	for _, raw := range disks {
		if _, err := declarationDriver(raw); err != nil {
			return nil, errors.New("DB3_STORAGE_DISKS must map disk names to disk config with a driver")
		}
	}
	return disks, nil
}

// DescribeDisks merges app configuration, discovered names and the selected default.
// Use discovered for host declarations and registered instances. Only app configurations
// contribute driver labels. An otherwise unlabelled disk named local uses the local label.
func DescribeDisks(defaultName string, configured map[string]string, discovered ...string) []DiskDescription {
	names := make(map[string]struct{}, len(configured)+len(discovered)+1)
	names[defaultName] = struct{}{}
	for name := range configured {
		names[name] = struct{}{}
	}
	for _, name := range discovered {
		names[name] = struct{}{}
	}
	ordered := sortDiskNames(slices.Collect(maps.Keys(names)))
	description := make([]DiskDescription, 0, len(ordered))
	for _, name := range ordered {
		var driver *string
		if label, ok := configured[name]; ok {
			driver = &label
		} else if name == "local" {
			label := "local"
			driver = &label
		}
		description = append(description, DiskDescription{Name: name, Driver: driver, Default: name == defaultName})
	}
	return description
}

// sortDiskNames orders names by ECMAScript UTF-16 code units and leaves spelling intact.
func sortDiskNames(names []string) []string {
	slices.SortFunc(names, func(left, right string) int {
		return slices.Compare(utf16.Encode([]rune(left)), utf16.Encode([]rune(right)))
	})
	return names
}
