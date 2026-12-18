// Package teststorage exercises shared fixtures through real disk implementations.
package teststorage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/storage"
)

// Paths describes the shared portable and retained names used by the disk tests.
type Paths struct {
	Version                               int
	Folder, DirectoryAlias, File, Payload string
	Copy, CopyAlias, Moved, MoveAlias     string
	Legacy, LegacyPayload                 string
	Aliases, Invalid                      []string
}

// ReadPaths loads the same test data from the checkout or a staged candidate.
func ReadPaths(t *testing.T) Paths {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "storage-paths-v1.json"))
	require(t, err)
	var fixture Paths
	require(t, json.Unmarshal(raw, &fixture))
	if fixture.Version != 1 || len(fixture.Aliases) == 0 || len(fixture.Invalid) == 0 {
		t.Fatal("incomplete storage path fixture")
	}
	return fixture
}

// CheckPaths verifies canonical operations through a real disk and exact reads of retained objects.
func CheckPaths(t *testing.T, ctx context.Context, disk interface {
	storage.FileDisk
	ReadStored(context.Context, string) (io.ReadCloser, error)
}, fixture Paths, hasLegacy bool) {
	t.Helper()
	_, err := disk.Write(ctx, fixture.Aliases[0], strings.NewReader(fixture.Payload))
	require(t, err)
	address, err := disk.URL(fixture.File)
	require(t, err)
	for _, alias := range fixture.Aliases {
		reader, err := disk.Read(ctx, alias)
		require(t, err)
		checkBytes(t, reader, fixture.Payload)
		info, err := disk.Stat(ctx, alias)
		require(t, err)
		if info.Path != fixture.File || info.Size != int64(len(fixture.Payload)) {
			t.Fatalf("alias resolved to wrong metadata: %+v", info)
		}
		resolved, err := disk.URL(alias)
		require(t, err)
		if resolved != address {
			t.Fatalf("alias resolved to a different URL: %q", resolved)
		}
	}
	want := []string{fixture.File}
	if hasLegacy {
		want = append(want, fixture.Legacy)
		reader, err := disk.ReadStored(ctx, fixture.Legacy)
		require(t, err)
		checkBytes(t, reader, fixture.LegacyPayload)
	}
	var got []string
	for entry, err := range disk.List(ctx, fixture.DirectoryAlias, false) {
		require(t, err)
		got = append(got, entry.Path)
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("listing changed stored keys: got %q, want %q", got, want)
	}
	require(t, disk.Move(ctx, fixture.Aliases[0], fixture.File))
	require(t, disk.Copy(ctx, fixture.File, fixture.CopyAlias))
	require(t, disk.Move(ctx, fixture.CopyAlias, fixture.MoveAlias))
	if exists, err := disk.Exists(ctx, fixture.Copy); err != nil || exists {
		t.Fatalf("copy still present after move: %t, %v", exists, err)
	}
	reader, err := disk.Read(ctx, fixture.Moved)
	require(t, err)
	checkBytes(t, reader, fixture.Payload)
	require(t, disk.Remove(ctx, fixture.MoveAlias))
	require(t, disk.Remove(ctx, fixture.Aliases[2]))
	for _, key := range append(fixture.Invalid, fixture.Legacy) {
		if _, err := disk.Write(ctx, key, strings.NewReader("refused")); !errors.Is(err, fs.ErrInvalid) {
			t.Fatalf("write should reject %q: %v", key, err)
		}
	}
	if file, err := disk.Read(ctx, fixture.Legacy); !errors.Is(err, fs.ErrInvalid) {
		if file != nil {
			_ = file.Close()
		}
		t.Fatalf("caller read should reject the legacy spelling: %v", err)
	}
}

// checkBytes reads and closes the chosen stream even if its contents differ from the fixture.
func checkBytes(t *testing.T, reader io.ReadCloser, want string) {
	t.Helper()
	contents, err := io.ReadAll(io.LimitReader(reader, 4096))
	require(t, errors.Join(err, reader.Close()))
	if string(contents) != want {
		t.Fatalf("unexpected storage contents %q", contents)
	}
}

// require stops the fixture at the failing operation.
func require(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
