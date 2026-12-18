package media

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/storage"
)

// TestStoreVersionTracksItemIdentity verifies metadata inheritance and retirement during an upload.
func TestStoreVersionTracksItemIdentity(t *testing.T) {
	pool := newTreeDatabase(t)
	ctx := t.Context()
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
	library, err := manager.LibraryFor(ctx, "test.edits", "owner", "files")
	if err != nil {
		t.Fatal(err)
	}
	original, placement, err := manager.StoreVisibleFileWithOptions(ctx, library, "report.txt", "text/plain",
		strings.NewReader("Original"), PlacementOptions{Name: "review.txt"}, StoreOptions{Visibility: storage.VisibilityPublic})
	if err != nil || original.Visibility != storage.VisibilityPublic {
		t.Fatalf("public placement: %+v, %v", original, err)
	}
	source := "review-export"
	tag := json.RawMessage(`{"stage":"approved"}`)
	edited, err := manager.StoreVersion(ctx, library, placement.ID, strings.NewReader("Reviewed"),
		RevisionOptions{Name: "approved.md", MIMEType: "text/markdown", Source: &source, Meta: tag})
	if err != nil || edited.Path != placement.Path || edited.File.Visibility != storage.VisibilityPrivate {
		t.Fatalf("override revision: %+v, %v", edited, err)
	}
	inherited, err := manager.StoreVersion(ctx, library, placement.ID, strings.NewReader("Follow-up"), RevisionOptions{})
	if err != nil || inherited.ID != placement.ID || inherited.File.Name != "approved.md" || inherited.File.MIMEType != "text/markdown" ||
		inherited.Source == nil || *inherited.Source != source || inherited.Meta != nil {
		t.Fatalf("inherited revision: %+v, %v", inherited, err)
	}
	pinned, err := manager.FindItemVersion(ctx, library, placement.ID, edited.File.ID)
	if err != nil || pinned.Meta == nil || string(*pinned.Meta) != string(tag) {
		t.Fatalf("metadata on pinned revision: %+v, %v", pinned, err)
	}
	old, err := manager.FindItemVersion(ctx, library, placement.ID, original.ID)
	if err != nil || old.File != original {
		t.Fatalf("original placement was not retained as history: %+v, %v", old, err)
	}

	started, resume := make(chan struct{}), make(chan struct{})
	finished := make(chan error, 1)
	defer func() {
		if resume != nil {
			close(resume)
		}
	}()
	reader := &gatedRevisionReader{started: started, resume: resume, input: strings.NewReader("Stale editor")}
	go func() {
		_, writeErr := manager.StoreVersion(ctx, library, placement.ID, reader, RevisionOptions{})
		finished <- writeErr
	}()
	select {
	case <-started:
	case err := <-finished:
		t.Fatalf("edit did not reach storage: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("edit did not begin streaming")
	}
	if err := manager.DeleteVersionedItem(ctx, library, placement.ID); err != nil {
		t.Fatal(err)
	}
	replacement, created, err := manager.StoreItemVersionWithOptions(ctx, library, placement.Path, "text/plain",
		strings.NewReader("Replacement"), VersionOptions{StoreOptions: StoreOptions{Visibility: storage.VisibilityPublic}})
	if err != nil || !created || replacement.ID == placement.ID {
		t.Fatalf("replacement: %+v, %v", replacement, err)
	}
	close(resume)
	resume = nil
	select {
	case err := <-finished:
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("stale edit must fail without retargeting: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stale edit did not finish")
	}
	current, err := manager.FindItemVersion(ctx, library, replacement.ID, "")
	if err != nil || current.File != replacement.File || current.File.Visibility != storage.VisibilityPublic {
		t.Fatalf("replacement head changed: %+v, %v", current, err)
	}
	if files, err := manager.PendingUploads(ctx, library); err != nil || len(files) != 0 {
		t.Fatalf("refused bytes left in the pending ledger: %+v, %v", files, err)
	}
}

// gatedRevisionReader admits the edit to storage, then waits for the test to change the target.
type gatedRevisionReader struct {
	started chan struct{}
	resume  <-chan struct{}
	input   io.Reader
}

// Read hands the real storage service its bytes only after the test releases the first read.
func (r *gatedRevisionReader) Read(buffer []byte) (int, error) {
	if r.started != nil {
		close(r.started)
		r.started = nil
		<-r.resume
	}
	return r.input.Read(buffer)
}
