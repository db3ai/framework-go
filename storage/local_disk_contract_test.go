package storage_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/teststorage"
	"github.com/db3ai/framework-go/storage"
)

type localDiskFixture struct {
	Version                                         int
	Disk, Folder, Staged, Retained, Missing, Mirror string
	Published, Payload, PreviousPayload, Modified   string
	DeliveryBase                                    string
	CopyPermissions                                 []struct{ Name, Mode, DestinationMode string }
}

// TestNamedLocalDiskOperations reopens and publishes a retained file through the configured disk.
func TestNamedLocalDiskOperations(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the named local disk fixture")
	}
	data, err := os.ReadFile(filepath.Join(root, "fixtures", "notes-local-storage-v1.json"))
	requireLocalSuccess(t, err)
	var fixture localDiskFixture
	requireLocalSuccess(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unexpected local storage fixture version")
	}
	archiveRoot := t.TempDir()
	archive := openLocalFixture(t, archiveRoot, fixture.DeliveryBase)
	primary := openLocalFixture(t, t.TempDir(), "")
	registry, err := storage.NewDisks("local", map[string]storage.Disk{
		"local": primary, fixture.Disk: archive, "stream": struct{ storage.Disk }{primary},
	})
	requireLocalSuccess(t, err)
	if _, err := registry.FileDisk("stream"); !errors.Is(err, storage.ErrUnavailableCapability) {
		t.Fatalf("stream-only registration returned %v", err)
	}
	if _, err := registry.FileDisk("unknown"); !errors.Is(err, storage.ErrUnknownDisk) {
		t.Fatalf("unknown registration returned %v", err)
	}
	disk, err := registry.FileDisk(fixture.Disk)
	requireLocalSuccess(t, err)
	ctx := t.Context()
	_, err = disk.Write(ctx, fixture.Staged, strings.NewReader(fixture.Payload))
	requireLocalSuccess(t, err)
	_, err = disk.Write(ctx, fixture.Retained, strings.NewReader(fixture.PreviousPayload))
	requireLocalSuccess(t, err)
	modified, err := time.Parse(time.RFC3339Nano, fixture.Modified)
	requireLocalSuccess(t, err)
	requireLocalSuccess(t, os.Chtimes(filepath.Join(archiveRoot, fixture.Staged), modified, modified))
	if found, err := primary.Exists(ctx, fixture.Staged); found || err != nil {
		t.Fatalf("the default disk should not contain a file from the named disk: %t %v", found, err)
	}
	info, err := disk.Stat(ctx, fixture.Staged)
	requireLocalSuccess(t, err)
	if info.Size != int64(len(fixture.Payload)) || info.ContentType != "application/json" || !info.LastModified.Equal(modified) {
		t.Fatalf("unexpected private export metadata: %+v", info)
	}
	checkLocalListing(t, disk, fixture)
	teststorage.CheckListings(t, ctx, disk, "local", archiveRoot)

	if err := disk.Move(ctx, fixture.Missing, fixture.Retained); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a missing source returned %v", err)
	}
	checkLocalText(t, ctx, disk, fixture.Retained, fixture.PreviousPayload)
	requireLocalSuccess(t, disk.Copy(ctx, fixture.Staged, fixture.Mirror))
	checkLocalText(t, ctx, disk, fixture.Staged, fixture.Payload)
	requireLocalSuccess(t, disk.Move(ctx, fixture.Staged, fixture.Published))
	if found, err := disk.Exists(ctx, fixture.Staged); found || err != nil {
		t.Fatalf("published file retained its staging key: %t %v", found, err)
	}
	address, err := disk.URL(fixture.Published)
	requireLocalSuccess(t, err)
	if address != fixture.DeliveryBase+"/"+strings.ReplaceAll(fixture.Published, " ", "%20") {
		t.Fatalf("unexpected delivery URL %q", address)
	}
	reopened, err := storage.NewDisks(fixture.Disk, map[string]storage.Disk{
		fixture.Disk: openLocalFixture(t, archiveRoot, fixture.DeliveryBase),
	})
	requireLocalSuccess(t, err)
	disk, err = reopened.FileDisk(reopened.DefaultName())
	requireLocalSuccess(t, err)
	checkLocalText(t, ctx, disk, fixture.Published, fixture.Payload)
	checkLocalText(t, ctx, disk, fixture.Mirror, fixture.Payload)
	if runtime.GOOS != "windows" && runtime.GOOS != "plan9" {
		checkLocalCopyPermissions(t, disk, archiveRoot, fixture)
	}
	checkPortableLocalPaths(t, archive, archiveRoot)
}

// checkPortableLocalPaths keeps exact old Unix keys reachable through the retained file API.
func checkPortableLocalPaths(t *testing.T, disk *storage.Local, root string) {
	t.Helper()
	paths := teststorage.ReadPaths(t)
	legacyExists := runtime.GOOS != "windows" && runtime.GOOS != "plan9"
	if legacyExists {
		requireLocalSuccess(t, os.MkdirAll(filepath.Join(root, paths.Folder), 0700))
		requireLocalSuccess(t, os.WriteFile(filepath.Join(root, paths.Legacy), []byte(paths.LegacyPayload), 0600))
	}
	teststorage.CheckPaths(t, t.Context(), disk, paths, legacyExists)
	teststorage.CheckReads(t, t.Context(), disk, false)
	if legacyExists {
		removed, err := disk.DeleteStored(t.Context(), paths.Legacy)
		if err != nil || !removed {
			t.Fatalf("retire stored file: %t, %v", removed, err)
		}
		checkLiteralBackslashKey(t, disk, root, paths)
	}
}

// checkLiteralBackslashKey keeps an earlier literal Unix filename distinct from its portable alias.
func checkLiteralBackslashKey(t *testing.T, disk *storage.Local, root string, paths teststorage.Paths) {
	t.Helper()
	ctx := t.Context()
	literal := strings.ReplaceAll(paths.File, "/", "\\")
	requireLocalSuccess(t, os.WriteFile(filepath.Join(root, literal), []byte(paths.LegacyPayload), 0600))
	_, err := disk.Write(ctx, literal, strings.NewReader(paths.Payload))
	requireLocalSuccess(t, err)
	checkLocalText(t, ctx, disk, literal, paths.Payload)
	reader, err := disk.ReadStored(ctx, literal)
	requireLocalSuccess(t, err)
	body, err := io.ReadAll(io.LimitReader(reader, 4096))
	requireLocalSuccess(t, errors.Join(err, reader.Close()))
	if string(body) != paths.LegacyPayload {
		t.Fatalf("retained filename resolved to the alias: %q", body)
	}
}

// checkLocalCopyPermissions uses host-seeded files to exercise existing public, private, and group-readable modes.
func checkLocalCopyPermissions(t *testing.T, disk storage.FileDisk, root string, fixture localDiskFixture) {
	t.Helper()
	if len(fixture.CopyPermissions) == 0 {
		t.Fatal("the fixture must define local permissions")
	}
	for _, example := range fixture.CopyPermissions {
		t.Run(example.Name, func(t *testing.T) {
			mode, err := strconv.ParseUint(example.Mode, 8, 32)
			requireLocalSuccess(t, err)
			previous, err := strconv.ParseUint(example.DestinationMode, 8, 32)
			requireLocalSuccess(t, err)
			folder := "permissions/" + example.Name
			source, fresh := folder+"/source.json", folder+"/new/copy.json"
			replaced, moved := folder+"/replace.json", folder+"/move.json"
			requireLocalSuccess(t, os.MkdirAll(filepath.Join(root, folder), 0700))
			writeLocalMode(t, root, source, fixture.Payload, fs.FileMode(mode))
			for _, key := range []string{replaced, moved} {
				writeLocalMode(t, root, key, fixture.PreviousPayload, fs.FileMode(previous))
			}
			ctx := t.Context()
			requireLocalSuccess(t, disk.Copy(ctx, source, fresh))
			requireLocalSuccess(t, disk.Copy(ctx, source, replaced))
			checkLocalText(t, ctx, disk, source, fixture.Payload)
			requireLocalSuccess(t, disk.Move(ctx, source, moved))
			if exists, err := disk.Exists(ctx, source); err != nil || exists {
				t.Fatalf("moved source remains: %t %v", exists, err)
			}

			oversized := folder + "/oversized.json"
			writeLocalMode(t, root, oversized, strings.Repeat("x", 4097), fs.FileMode(previous))
			if err := disk.Copy(ctx, oversized, replaced); !errors.Is(err, storage.ErrFileTooLarge) {
				t.Fatalf("oversized copy returned %v", err)
			}
			for _, key := range []string{fresh, replaced, moved} {
				checkLocalText(t, ctx, disk, key, fixture.Payload)
				info, err := os.Stat(filepath.Join(root, key))
				requireLocalSuccess(t, err)
				if uint64(info.Mode().Perm()) != mode {
					t.Fatalf("%s has mode %04o, want %04o", key, info.Mode().Perm(), mode)
				}
			}
		})
	}
}

// writeLocalMode stages a pre-existing fixture file independently of the disk's default creation mode.
func writeLocalMode(t *testing.T, root, key, content string, mode fs.FileMode) {
	t.Helper()
	path := filepath.Join(root, key)
	requireLocalSuccess(t, os.WriteFile(path, []byte(content), 0600))
	requireLocalSuccess(t, os.Chmod(path, mode))
}

// openLocalFixture closes the disk before its test directory is removed.
func openLocalFixture(t *testing.T, path, baseURL string) *storage.Local {
	t.Helper()
	disk, err := storage.OpenLocalWithURL(path, 4096, baseURL)
	requireLocalSuccess(t, err)
	t.Cleanup(func() { requireLocalSuccess(t, disk.Close()) })
	return disk
}

// checkLocalListing compares the shallow directory projection and the recursively visible artifact.
func checkLocalListing(t *testing.T, disk storage.FileDisk, fixture localDiskFixture) {
	t.Helper()
	var shallow []string
	for entry, err := range disk.List(t.Context(), fixture.Folder, false) {
		requireLocalSuccess(t, err)
		name := entry.Path
		if entry.Directory {
			name += "/"
		}
		shallow = append(shallow, name)
	}
	slices.Sort(shallow)
	if !slices.Equal(shallow, []string{fixture.Retained, fixture.Folder + "/staging/"}) {
		t.Fatalf("unexpected shallow listing: %v", shallow)
	}
	for entry, err := range disk.List(t.Context(), fixture.Folder, true) {
		requireLocalSuccess(t, err)
		if !entry.Directory && entry.Path == fixture.Staged {
			return
		}
	}
	t.Fatal("the recursive listing omitted the staged artifact")
}

// checkLocalText compares exact bytes reopened from the selected disk.
func checkLocalText(t *testing.T, ctx context.Context, disk storage.Disk, key, want string) {
	t.Helper()
	reader, err := disk.Read(ctx, key)
	requireLocalSuccess(t, err)
	defer reader.Close()
	actual, err := io.ReadAll(io.LimitReader(reader, 4097))
	requireLocalSuccess(t, err)
	if string(actual) != want {
		t.Fatalf("unexpected text for %s: %q", key, actual)
	}
}

// requireLocalSuccess reports failures at the fixture call site.
func requireLocalSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
