package storage_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/storage"
)

// TestSharedDiskProviders verifies registration, retry and replacement over real private disks.
func TestSharedDiskProviders(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR to the shared contracts")
	}
	source, err := os.ReadFile(filepath.Join(contracts, "fixtures", "storage-providers-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version                                                        int
		Driver, Default, Later, Extra                                  string
		Names                                                          []string
		Configured, Provided                                           map[string]json.RawMessage
		HostDirectory, ReplacementDirectory, Key, Payload, Replacement string
	}
	if err := json.Unmarshal(source, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("invalid fixture: %v", err)
	}
	disks, err := storage.ConfigureDisks(fixture.Default, fixture.Configured, fixture.Provided)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(disks.DiskNames(), fixture.Names) {
		t.Fatalf("unopened names: %v", disks.DiskNames())
	}
	if _, err := disks.Disk("missing"); !errors.Is(err, storage.ErrUnknownDisk) {
		t.Fatalf("undeclared disk: %v", err)
	}
	if _, err := disks.Disk(disks.DefaultName()); !errors.Is(err, storage.ErrUnknownDriver) {
		t.Fatalf("unregistered driver: %v", err)
	}
	root := t.TempDir()
	var opened []string
	open := func(directory string) (storage.Disk, error) {
		opened = append(opened, directory)
		return fixtureLocalDisk(t, filepath.Join(root, directory)), nil
	}
	attempts := 0
	temporary := errors.New("temporary factory failure")
	if err := disks.RegisterDriver(fixture.Driver, func(_ string, declaration json.RawMessage) (storage.Disk, error) {
		attempts++
		if attempts == 1 {
			return nil, temporary
		}
		var config struct{ Directory string }
		if err := json.Unmarshal(declaration, &config); err != nil {
			return nil, err
		}
		return open(config.Directory)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := disks.Disk(disks.DefaultName()); !errors.Is(err, temporary) {
		t.Fatalf("factory failure: %v", err)
	}
	original, err := disks.Disk(disks.DefaultName())
	if err != nil {
		t.Fatal(err)
	}
	expectDiskBinding(t, disks, fixture.Default, original)
	if !slices.Equal(opened, []string{fixture.HostDirectory}) {
		t.Fatalf("opened directories: %v", opened)
	}
	if _, err := original.Write(t.Context(), fixture.Key, strings.NewReader(fixture.Payload)); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(root, fixture.HostDirectory, fixture.Key))
	if err != nil || string(content) != fixture.Payload {
		t.Fatalf("host-configured file: %q, %v", content, err)
	}
	if err := disks.RegisterDriver(fixture.Driver, func(string, json.RawMessage) (storage.Disk, error) {
		return open("new-factory")
	}); err != nil {
		t.Fatal(err)
	}
	expectDiskBinding(t, disks, disks.DefaultName(), original)
	later, err := disks.Disk(fixture.Later)
	if err != nil {
		t.Fatal(err)
	}
	expectDiskBinding(t, disks, fixture.Later, later)
	if !slices.Equal(opened, []string{fixture.HostDirectory, "new-factory"}) {
		t.Fatalf("factory update: %v", opened)
	}
	replacement := fixtureLocalDisk(t, filepath.Join(root, fixture.ReplacementDirectory))
	for _, name := range []string{fixture.Default, fixture.Extra} {
		if err := disks.SetDisk(name, replacement); err != nil {
			t.Fatal(err)
		}
		expectDiskBinding(t, disks, name, replacement)
	}
	if !slices.Equal(disks.DiskNames(), append(slices.Clone(fixture.Names), fixture.Extra)) {
		t.Fatalf("names after binding: %v", disks.DiskNames())
	}
	if _, err := replacement.Write(t.Context(), fixture.Key, strings.NewReader(fixture.Replacement)); err != nil {
		t.Fatal(err)
	}
	expectFixturePayload(t, original, fixture.Key, fixture.Payload)
	expectFixturePayload(t, replacement, fixture.Key, fixture.Replacement)
}

// TestSharedDiskProviderConcurrency checks per-name initialization and replacement ordering.
func TestSharedDiskProviderConcurrency(t *testing.T) {
	directory := t.TempDir()
	original := fixtureLocalDisk(t, filepath.Join(directory, "original"))
	independent := fixtureLocalDisk(t, filepath.Join(directory, "independent"))
	replacement := fixtureLocalDisk(t, filepath.Join(directory, "replacement"))
	disks, err := storage.ConfigureDisks("archive", map[string]json.RawMessage{
		"archive":  json.RawMessage(`{"driver":"fixture"}`),
		"separate": json.RawMessage(`{"driver":"fixture"}`),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	started, release := make(chan struct{}, 2), make(chan struct{})
	if err := disks.RegisterDriver("fixture", func(name string, _ json.RawMessage) (storage.Disk, error) {
		if name == "separate" {
			return independent, nil
		}
		started <- struct{}{}
		select {
		case <-release:
			return original, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	type lookup struct {
		disk storage.Disk
		err  error
	}
	openAsync := func(name string) <-chan lookup {
		result := make(chan lookup, 1)
		go func() {
			disk, err := disks.Disk(name)
			result <- lookup{disk, err}
		}()
		return result
	}
	first := openAsync("archive")
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first provider never opened")
	}
	second, separate := openAsync("archive"), openAsync("separate")
	select {
	case result := <-separate:
		if result.err != nil || result.disk != independent {
			t.Fatalf("unrelated disk: %v", result.err)
		}
	case <-ctx.Done():
		t.Fatal("one opening blocked unrelated disks")
	}
	waiting := make(chan error, 1)
	go func() { waiting <- disks.SetDisk("archive", replacement) }()
	close(release)
	for _, pending := range []<-chan lookup{first, second} {
		select {
		case result := <-pending:
			if result.err != nil || (result.disk != original && result.disk != replacement) {
				t.Fatalf("overlapping lookup: %v", result.err)
			}
		case <-ctx.Done():
			t.Fatal("lookup did not finish")
		}
	}
	select {
	case err := <-waiting:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("replacement did not finish")
	}
	if len(started) != 0 {
		t.Fatal("same-name lookups ran overlapping factories")
	}
	expectDiskBinding(t, disks, "archive", replacement)
}

// fixtureLocalDisk binds a real private directory owned by the test.
func fixtureLocalDisk(t *testing.T, root string) *storage.Local {
	t.Helper()
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	disk, err := storage.OpenLocal(root, 1024)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := disk.Close(); err != nil {
			t.Error(err)
		}
	})
	return disk
}

// expectDiskBinding ensures a resolved name retains the selected provider identity.
func expectDiskBinding(t *testing.T, disks *storage.Disks, name string, expected storage.Disk) {
	t.Helper()
	if disk, err := disks.Disk(name); err != nil || disk != expected {
		t.Fatalf("binding %q: %v", name, err)
	}
}

// expectFixturePayload checks the bytes still readable on this particular handle.
func expectFixturePayload(t *testing.T, disk storage.Disk, key, expected string) {
	t.Helper()
	reader, err := disk.Read(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	bytes, err := io.ReadAll(reader)
	if err != nil || string(bytes) != expected {
		t.Fatalf("retained bytes: %q, %v", bytes, err)
	}
}
