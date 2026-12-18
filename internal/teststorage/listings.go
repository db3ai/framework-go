package teststorage

import (
	"cmp"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/storage"
)

type listingRow struct {
	Path           string
	Directory      bool
	Size           *int64
	LastModifiedMS *int64
	MIMEType       string
}

// CheckListings verifies both traversal modes and the distinction between empty and unknown sizes.
// Local fixtures use root for the empty folder; the remote provider seeds its own response.
func CheckListings(t *testing.T, ctx context.Context, disk storage.FileDisk, provider, root string) {
	t.Helper()
	var fixture struct {
		Version          int
		Folder           string
		LocalFiles       map[string]string
		LocalDirectories []string
		Expected         map[string]struct{ Shallow, Deep []listingRow }
	}
	bytes, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "storage-listings-v1.json"))
	require(t, err)
	require(t, json.Unmarshal(bytes, &fixture))
	expected, ok := fixture.Expected[provider]
	if fixture.Version != 1 || !ok {
		t.Fatal("invalid listing fixture")
	}
	if provider == "local" {
		for _, path := range fixture.LocalDirectories {
			require(t, os.MkdirAll(filepath.Join(root, path), 0700))
		}
		for path, value := range fixture.LocalFiles {
			_, err := disk.Write(ctx, path, strings.NewReader(value))
			require(t, err)
		}
		info, err := disk.Stat(ctx, fixture.Folder+"/empty.txt")
		require(t, err)
		if info.Size != 0 {
			t.Fatalf("empty file size: %d", info.Size)
		}
	}
	checkListingRows(t, ctx, disk, fixture.Folder, false, expected.Shallow)
	checkListingRows(t, ctx, disk, fixture.Folder, true, expected.Deep)
}

// checkListingRows compares provider metadata without requiring a specific traversal order.
func checkListingRows(t *testing.T, ctx context.Context, disk storage.FileDisk, folder string, deep bool, expected []listingRow) {
	t.Helper()
	var rows []listingRow
	for entry, err := range disk.List(ctx, folder, deep) {
		require(t, err)
		row := listingRow{Path: entry.Path, Directory: entry.Directory, MIMEType: entry.ContentType}
		if size, known := entry.ByteSize(); known {
			row.Size = &size
		}
		if !entry.LastModified.IsZero() {
			stamp := entry.LastModified.UnixMilli()
			row.LastModifiedMS = &stamp
		}
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(left, right listingRow) int { return cmp.Compare(left.Path, right.Path) })
	if !reflect.DeepEqual(rows, expected) {
		actualJSON, _ := json.Marshal(rows)
		expectedJSON, _ := json.Marshal(expected)
		t.Fatalf("listing deep=%t: got %s, want %s", deep, actualJSON, expectedJSON)
	}
}
