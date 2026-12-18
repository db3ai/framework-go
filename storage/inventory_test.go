package storage_test

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/db3ai/framework-go/storage"
)

// TestSharedDiskInventory uses the portable fixture with real bound disks and unopened declarations.
func TestSharedDiskInventory(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared contracts")
	}
	source, err := os.ReadFile(filepath.Join(root, "fixtures", "storage-inventory-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version    int
		Default    string
		Configured map[string]string
		Provided   json.RawMessage
		Registered string
		Bound      []string
		Expected   []storage.DiskDescription
		Invalid    []string
	}
	if err := json.Unmarshal(source, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("invalid storage inventory fixture: %v", err)
	}
	declarations, err := storage.ProvidedDisks(string(fixture.Provided))
	if err != nil {
		t.Fatal(err)
	}
	if unset, err := storage.ProvidedDisks(""); err != nil || len(unset) != 0 {
		t.Fatalf("unset declarations: %v, %v", unset, err)
	}
	for _, invalid := range fixture.Invalid {
		if _, err := storage.ProvidedDisks(invalid); err == nil {
			t.Fatalf("accepted malformed disk configuration %q", invalid)
		}
	}
	disk, err := storage.OpenLocal(t.TempDir(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := disk.Close(); err != nil {
			t.Error(err)
		}
	})
	bindings := make(map[string]storage.Disk)
	for name := range fixture.Configured {
		bindings[name] = disk
	}
	bindings[fixture.Default] = disk
	bindings[fixture.Registered] = disk
	registry, err := storage.NewDisks(fixture.Default, bindings)
	if err != nil {
		t.Fatal(err)
	}
	names := registry.DiskNames()
	if !slices.Equal(names, fixture.Bound) || registry.DefaultName() != fixture.Default {
		t.Fatalf("bound inventory: %v, default %q", names, registry.DefaultName())
	}
	delete(bindings, fixture.Default)
	names[0] = "changed-copy"
	if active, err := registry.Disk(fixture.Default); err != nil || active != disk ||
		!slices.Equal(registry.DiskNames(), fixture.Bound) {
		t.Fatalf("default binding changed: %v", err)
	}
	if _, err := registry.Disk("remote"); !errors.Is(err, storage.ErrUnknownDisk) {
		t.Fatalf("a declaration became a bound disk: %v", err)
	}
	known := slices.AppendSeq(registry.DiskNames(), maps.Keys(declarations))
	if actual := storage.DescribeDisks(registry.DefaultName(), fixture.Configured, known...); !reflect.DeepEqual(actual, fixture.Expected) {
		got, _ := json.Marshal(actual)
		t.Fatalf("described inventory: %s", got)
	}
	if actual := storage.DescribeDisks("local", nil); len(actual) != 1 || actual[0].Name != "local" ||
		actual[0].Driver == nil || *actual[0].Driver != "local" || !actual[0].Default {
		t.Fatalf("implicit local default: %+v", actual)
	}
}
