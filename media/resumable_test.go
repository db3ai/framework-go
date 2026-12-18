package media

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// TestResumableUploadPreservesPartialRequest verifies interrupted bytes and the cross-process claim.
func TestResumableUploadPreservesPartialRequest(t *testing.T) {
	directory := t.TempDir()
	first, err := OpenResumableUploads(directory, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })
	second, err := OpenResumableUploads(directory, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = second.Close() })
	const prefix = "A private first part.\n"
	const tail = "The rest of the document.\n"
	const owner, scope = "owner", "notes:scope"
	kinds := []UploadKind{UploadText}
	started, err := first.Begin(owner, scope, int64(len(prefix+tail)), UploadOptions{Name: "review.txt", Kinds: kinds, MaxBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.WithUpload(started.ID, owner, scope, func(upload *ResumableUpload) error {
		if err := second.WithUpload(started.ID, owner, scope, func(*ResumableUpload) error { return nil }); !errors.Is(err, ErrUploadConflict) {
			t.Fatalf("the second store obtained the first store's claim: %v", err)
		}
		if err := second.WithUpload(started.ID, "another-owner", scope, func(*ResumableUpload) error { return nil }); !errors.Is(err, ErrUploadMissing) {
			t.Fatalf("the other owner saw the active claim: %v", err)
		}
		return upload.Append(0, io.MultiReader(strings.NewReader(prefix), iotest.ErrReader(io.ErrUnexpectedEOF)), kinds)
	}); err != nil {
		t.Fatal(err)
	}
	if err := second.WithUpload(started.ID, owner, scope, func(upload *ResumableUpload) error {
		if offset := upload.Progress().Offset; offset != int64(len(prefix)) {
			t.Fatalf("received offset = %d, want %d", offset, len(prefix))
		}
		if err := upload.Append(int64(len(prefix)), strings.NewReader(tail), kinds); err != nil {
			return err
		}
		file, err := upload.Open()
		if err != nil {
			return err
		}
		contents, err := io.ReadAll(file)
		if err = errors.Join(err, file.Close()); err != nil {
			return err
		}
		if string(contents) != prefix+tail {
			t.Fatalf("resumed contents = %q", contents)
		}
		return upload.Finish([]byte(`{"id":"receipt"}`))
	}); err != nil {
		t.Fatal(err)
	}
	completed, err := first.Progress(started.ID, owner, scope)
	if err != nil || completed.Offset != int64(len(prefix+tail)) || string(completed.Result) != `{"id":"receipt"}` {
		t.Fatalf("completed upload = %+v, %v", completed, err)
	}
}

// TestResumableUploadRejectsMismatchedVideo verifies the opt-in catalogue and first-byte check.
func TestResumableUploadRejectsMismatchedVideo(t *testing.T) {
	kinds := VideoUploadKinds()
	if accept, err := UploadAccept(kinds); err != nil || accept != ".mp4,.m4v,.mov,.qt,.webm" {
		t.Fatalf("video file types = %q, %v", accept, err)
	}
	store, err := OpenResumableUploads(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	const input = "This file is text."
	started, err := store.Begin("owner", "scope", int64(len(input)), UploadOptions{Name: "file.mp4", Kinds: kinds, MaxBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	var refused *UploadRefusal
	if err := store.WithUpload(started.ID, "owner", "scope", func(upload *ResumableUpload) error {
		return upload.Append(0, strings.NewReader(input), kinds)
	}); !errors.As(err, &refused) {
		t.Fatalf("mismatched video returned %v", err)
	}
	if _, err := store.Progress(started.ID, "owner", "scope"); !errors.Is(err, ErrUploadMissing) {
		t.Fatalf("rejected upload survived: %v", err)
	}
}
