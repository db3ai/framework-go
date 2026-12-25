package media

import (
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/db3ai/framework-go/storage"
)

// TestWordPictures verifies body ordering, private storage, replay and scoped retirement with the shared fixture.
func TestWordPictures(t *testing.T) {
	ctx := t.Context()
	pool := newTreeDatabase(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	disk, err := storage.OpenLocal(t.TempDir(), 8192)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	manager, err := New(pool, disk)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := manager.LibraryFor(ctx, "test.notes", "owner", "files")
	if err != nil {
		t.Fatal(err)
	}
	other, err := manager.LibraryFor(ctx, "test.notes", "other", "files")
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open("testdata/pictures.docx")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	file, err := manager.Store(ctx, owner, "Quote.docx", WordDocument, src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = manager.DocumentImages(ctx, other, file.ID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cross-library document: %v", err)
	}
	type outcome struct {
		pics DocumentPictures
		err  error
	}
	results := make(chan outcome, 2)
	for range 2 {
		go func() { pics, err := manager.DocumentImages(ctx, owner, file.ID); results <- outcome{pics, err} }()
	}
	a, b := <-results, <-results
	if a.err != nil || b.err != nil {
		t.Fatal(a.err, b.err)
	}
	if len(a.pics.Images) != 2 || len(b.pics.Images) != 2 || len(a.pics.Skipped) != 1 || a.pics.Skipped[0] != "image3.emf (a type the AI cannot read)" {
		t.Fatal(a, b)
	}
	first := a.pics.Images[0]
	if first.File.Name != "Quote 1.png" || first.Alt != "Old kitchen" || first.Before != "Kitchen refit quote The current kitchen & dining room:" || first.After != "Proposed layout below. A chart: Thanks, Ada" || a.pics.Images[1].File.Name != "Quote 2.jpeg" {
		t.Fatal(a.pics)
	}
	for i, pic := range a.pics.Images {
		if pic.File.ID != b.pics.Images[i].File.ID || pic.File.Visibility != storage.VisibilityPrivate {
			t.Fatal(pic)
		}
		if _, err = manager.File(ctx, other, pic.File.ID); !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
	}
	if err = manager.Delete(ctx, owner, file.ID); err != nil {
		t.Fatal(err)
	}
	for _, pic := range a.pics.Images {
		if _, err = manager.File(ctx, owner, pic.File.ID); !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
	}
}
