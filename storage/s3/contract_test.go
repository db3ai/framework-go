package s3_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/db3ai/framework-go/internal/teststorage"
	"github.com/db3ai/framework-go/storage"
	s3 "github.com/db3ai/framework-go/storage/s3"
)

type storageFixture struct {
	Version                                               int
	Source, Companion, Nested, DirectoryMarker, PublicURL string
	ContentType, Modified, Previous                       string
	Content                                               []byte
	Copies, Moves                                         []copyCase
}

type copyCase struct {
	Destination string
	OK          bool
}

// TestSharedS3DeleteStorage checks the reported result of confirmed and refused deletions.
func TestSharedS3DeleteStorage(t *testing.T) {
	endpoint := os.Getenv("DB3_SHARED_S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("run contracts/test-storage-s3.mjs for the shared S3 provider")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" {
		t.Fatal("the test provider must be on local loopback")
	}
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "storage-s3-delete-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Version int
		Cases   []struct {
			Path     string
			Attempts []struct {
				Status int
				Result *bool
			}
		}
		GoCleanup struct{ Path string }
	}
	if err := json.Unmarshal(data, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("invalid S3 deletion fixture: %v (version %d)", err, fixture.Version)
	}
	remote, err := s3.OpenProvided(os.Getenv("DB3_STORAGE_DISKS"), "remote", s3.Options{MaxBytes: 64, SpoolDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	disks, err := storage.NewDisks("remote", map[string]storage.Disk{"remote": remote})
	if err != nil {
		t.Fatal(err)
	}
	disk, err := disks.FileDeleter("remote")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, test := range fixture.Cases {
		for _, attempt := range test.Attempts {
			found, err := disk.DeleteFile(ctx, test.Path)
			if attempt.Result == nil {
				want := s3.ErrProvider
				if attempt.Status == 404 {
					want = fs.ErrNotExist
				}
				if found || !errors.Is(err, want) {
					t.Fatalf("refused delete %s: %t, %v", test.Path, found, err)
				}
			} else if err != nil || found != *attempt.Result {
				t.Fatalf("confirmed delete %s: %t, %v", test.Path, found, err)
			}
		}
	}
	if err := remote.Remove(ctx, fixture.GoCleanup.Path); err != nil {
		t.Fatalf("idempotent cleanup: %v", err)
	}
}

// TestSharedS3Storage runs actual signed SDK operations against the common loopback provider.
func TestSharedS3Storage(t *testing.T) {
	endpoint := os.Getenv("DB3_SHARED_S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("run contracts/test-storage-s3.mjs for the shared S3 provider")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" {
		t.Fatal("the test provider must be on local loopback")
	}
	fixture := readFixture(t)
	original := fixture.Content
	spool := t.TempDir()
	remote, err := s3.OpenProvided(os.Getenv("DB3_STORAGE_DISKS"), "remote", s3.Options{MaxBytes: 64, SpoolDir: spool})
	if err != nil {
		t.Fatal(err)
	}
	disks, err := storage.NewDisks("remote", map[string]storage.Disk{"remote": remote})
	if err != nil {
		t.Fatal(err)
	}
	disk, err := disks.FileDisk("remote")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if count, err := disk.Write(ctx, fixture.Source, bytes.NewReader(original)); err != nil || count != int64(len(original)) {
		t.Fatalf("write returned %d bytes and %v", count, err)
	}
	requireBytes(t, ctx, disk, fixture.Source, original)
	modified, err := time.Parse(time.RFC3339Nano, fixture.Modified)
	if err != nil {
		t.Fatal(err)
	}
	if stat, err := disk.Stat(ctx, fixture.Source); err != nil || stat.Size != int64(len(original)) ||
		stat.ContentType != fixture.ContentType || !stat.LastModified.Equal(modified) {
		t.Fatalf("unexpected metadata: %+v %v", stat, err)
	}
	if address, err := disk.URL(fixture.Source); err != nil || address != fixture.PublicURL {
		t.Fatalf("unexpected URL: %s %v", address, err)
	}
	if _, err := disk.Write(ctx, fixture.Companion, strings.NewReader(fixture.Previous)); err != nil {
		t.Fatal(err)
	}
	if _, err := disk.Write(ctx, fixture.Nested, strings.NewReader(fixture.Previous)); err != nil {
		t.Fatal(err)
	}
	checkListings(t, ctx, disk, fixture, modified)
	teststorage.CheckListings(t, ctx, disk, "s3", "")
	for _, path := range []string{fixture.Companion, fixture.Nested} {
		if err := disk.Remove(ctx, path); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := disk.Read(ctx, "../outside"); !errors.Is(err, fs.ErrInvalid) {
		t.Fatal("accepted a storage traversal")
	}
	if _, err := disk.Write(ctx, fixture.Source, strings.NewReader(strings.Repeat("x", 65))); !errors.Is(err, s3.ErrFileTooLarge) {
		t.Fatalf("unexpected overflow result: %v", err)
	}
	failedReader := errors.New("input interrupted")
	source := io.MultiReader(strings.NewReader("partial"), iotest.ErrReader(failedReader))
	if _, err := disk.Write(ctx, fixture.Source, source); !errors.Is(err, failedReader) {
		t.Fatalf("unexpected interrupted write result: %v", err)
	}
	requireBytes(t, ctx, disk, fixture.Source, original)

	checkCopies(t, ctx, disk, fixture)
	for _, move := range fixture.Moves {
		if _, err := disk.Write(ctx, move.Destination, strings.NewReader(fixture.Previous)); err != nil {
			t.Fatal(err)
		}
		err := disk.Move(ctx, fixture.Source, move.Destination)
		if move.OK {
			if err != nil {
				t.Fatal(err)
			}
			if _, err := disk.Read(ctx, fixture.Source); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("source should be absent after the copy: %v", err)
			}
			requireBytes(t, ctx, disk, move.Destination, original)
		} else {
			if !errors.Is(err, s3.ErrProvider) {
				t.Fatalf("move should fail for %s: %v", move.Destination, err)
			}
			requireBytes(t, ctx, disk, fixture.Source, original)
			requireBytes(t, ctx, disk, move.Destination, []byte(fixture.Previous))
		}
		if err := disk.Remove(ctx, move.Destination); err != nil {
			t.Fatal(err)
		}
	}
	paths := teststorage.ReadPaths(t)
	teststorage.CheckPaths(t, ctx, remote, paths, true)
	teststorage.CheckReads(t, ctx, disk, true)
	if err := remote.RemoveStored(ctx, paths.Legacy); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(spool); err != nil || len(entries) != 0 {
		t.Fatalf("local staging not cleaned up: %v %v", entries, err)
	}
}

// checkListings verifies lazy traversal and preserves the provider's file metadata.
func checkListings(t *testing.T, ctx context.Context, disk storage.FileDisk, fixture storageFixture, modified time.Time) {
	t.Helper()
	firstSeen := false
	for entry, err := range disk.List(ctx, "incoming/", true) {
		if err != nil || !entry.Directory || entry.Path+"/" != fixture.DirectoryMarker {
			t.Fatalf("unexpected first directory marker: %+v %v", entry, err)
		}
		firstSeen = true
		break
	}
	if !firstSeen {
		t.Fatal("the listing omitted a pre-existing directory marker")
	}
	for _, deep := range []bool{false, true} {
		var paths []string
		for entry, err := range disk.List(ctx, "incoming/", deep) {
			if err != nil {
				t.Fatal(err)
			}
			path := entry.Path
			if entry.Directory {
				path += "/"
			}
			if entry.Path == fixture.Source && (entry.Size != int64(len(fixture.Content)) || !entry.LastModified.Equal(modified)) {
				t.Fatalf("unexpected listed metadata: %+v", entry)
			}
			paths = append(paths, path)
		}
		subtree := "incoming/sub/"
		if deep {
			subtree = fixture.Nested
		}
		slices.Sort(paths)
		want := []string{fixture.DirectoryMarker, fixture.Companion, fixture.Source, subtree}
		slices.Sort(want)
		if !slices.Equal(paths, want) {
			t.Fatalf("unexpected listing (deep %t): %v", deep, paths)
		}
	}
}

// checkCopies confirms that a copy preserves the source and publishes only an acknowledged destination.
func checkCopies(t *testing.T, ctx context.Context, disk storage.FileDisk, fixture storageFixture) {
	t.Helper()
	for _, operation := range fixture.Copies {
		if _, err := disk.Write(ctx, operation.Destination, strings.NewReader(fixture.Previous)); err != nil {
			t.Fatal(err)
		}
		err := disk.Copy(ctx, fixture.Source, operation.Destination)
		if operation.OK {
			if err != nil {
				t.Fatal(err)
			}
			requireBytes(t, ctx, disk, operation.Destination, fixture.Content)
			if stat, err := disk.Stat(ctx, operation.Destination); err != nil || stat.ContentType != fixture.ContentType {
				t.Fatalf("copy did not preserve provider metadata: %+v %v", stat, err)
			}
		} else {
			if !errors.Is(err, s3.ErrProvider) {
				t.Fatalf("copy should fail for %s: %v", operation.Destination, err)
			}
			requireBytes(t, ctx, disk, operation.Destination, []byte(fixture.Previous))
		}
		requireBytes(t, ctx, disk, fixture.Source, fixture.Content)
		if err := disk.Remove(ctx, operation.Destination); err != nil {
			t.Fatal(err)
		}
	}
}

// readFixture resolves the edition-independent disk inputs.
func readFixture(t *testing.T) storageFixture {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "storage-s3-v2.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture storageFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 2 {
		t.Fatal("unexpected storage fixture version")
	}
	return fixture
}

// requireBytes consumes the real provider stream and checks the exact object value.
func requireBytes(t *testing.T, ctx context.Context, disk storage.Disk, key string, expected []byte) {
	t.Helper()
	reader, err := disk.Read(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	actual, err := io.ReadAll(io.LimitReader(reader, int64(len(expected))+1))
	if err != nil || !bytes.Equal(actual, expected) {
		t.Fatalf("unexpected file bytes for %s: received %d bytes, expected %d: %v", key, len(actual), len(expected), err)
	}
}
