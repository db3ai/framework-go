package media

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/db3ai/framework-go/storage"
)

type spreadsheetFileFixture struct{ MIMEType, Text, Path string }

type spreadsheetPageFixture struct {
	RowsInput
	File, Error string
	Want        Rows
}

type spreadsheetFixture struct {
	Files map[string]spreadsheetFileFixture
	Cases []spreadsheetPageFixture
}

// loadSpreadsheetFixture loads the portable cases used by both spreadsheet entry points.
func loadSpreadsheetFixture(t *testing.T) (string, spreadsheetFixture) {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for portable spreadsheet cases")
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "spreadsheet-rows-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture spreadsheetFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	return root, fixture
}

// contents opens a checked-in workbook or returns the delimited fixture bytes.
func (file spreadsheetFileFixture) contents(t *testing.T, root string) []byte {
	t.Helper()
	if file.Path == "" {
		return []byte(file.Text)
	}
	contents, err := os.ReadFile(filepath.Join(root, file.Path))
	if err != nil {
		t.Fatal(err)
	}
	return contents
}

// verify compares a public reader's page or documented error with the shared expectation.
func (page spreadsheetPageFixture) verify(t *testing.T, rows Rows, err error) {
	t.Helper()
	if page.Error != "" {
		if err == nil || !strings.Contains(err.Error(), page.Error) {
			t.Fatalf("wanted error containing %q, got %v", page.Error, err)
		}
		return
	}
	if err != nil || !reflect.DeepEqual(rows, page.Want) {
		t.Fatalf("read(%+v) = %#v (%v), want %#v", page.RowsInput, rows, err, page.Want)
	}
}

// TestSpreadsheetRowsContract checks page and sheet selection from fragmented input streams.
func TestSpreadsheetRowsContract(t *testing.T) {
	root, fixture := loadSpreadsheetFixture(t)
	for _, page := range fixture.Cases {
		t.Run(page.File, func(t *testing.T) {
			file := fixture.Files[page.File]
			input := iotest.OneByteReader(bytes.NewReader(file.contents(t, root)))
			rows, err := ReadSpreadsheetRows(t.Context(), input, file.MIMEType, page.RowsInput)
			page.verify(t, rows, err)
		})
	}
}

// TestManagedSpreadsheetRowsContract reads private stored files and verifies the library boundary.
func TestManagedSpreadsheetRowsContract(t *testing.T) {
	root, fixture := loadSpreadsheetFixture(t)
	pool := newTreeDatabase(t)
	ctx := t.Context()
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	disk, err := storage.OpenLocal(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	manager, err := New(pool, disk)
	if err != nil {
		t.Fatal(err)
	}
	library, err := manager.LibraryFor(ctx, "notes.spreadsheet", "owner", "files")
	if err != nil {
		t.Fatal(err)
	}
	other, err := manager.LibraryFor(ctx, "notes.spreadsheet", "other", "files")
	if err != nil {
		t.Fatal(err)
	}
	ids := make(map[string]string, len(fixture.Files))
	for name, file := range fixture.Files {
		stored, err := manager.Store(ctx, library, name, file.MIMEType, bytes.NewReader(file.contents(t, root)))
		if err != nil {
			t.Fatal(err)
		}
		ids[name] = stored.ID
	}
	for _, page := range fixture.Cases {
		t.Run(page.File, func(t *testing.T) {
			rows, err := manager.ReadRows(t.Context(), library, ids[page.File], page.RowsInput)
			page.verify(t, rows, err)
		})
	}
	id := ids["csv"]
	if _, err := manager.ReadRows(ctx, other, id, RowsInput{Count: 1}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong library: %v", err)
	}
	if err := manager.Delete(ctx, library, id); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ReadRows(ctx, library, id, RowsInput{Count: 1}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("removed spreadsheet: %v", err)
	}
}
