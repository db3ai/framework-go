package storage_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/storage"
)

// TestLocalPreservesPreviousFile checks atomic replacement and confinement.
func TestLocalPreservesPreviousFile(t *testing.T) {
	directory := t.TempDir()
	disk, err := storage.OpenLocal(directory, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	if err := disk.Put("users/example.txt", strings.NewReader("saved")); err != nil {
		t.Fatal(err)
	}
	if err := disk.Put("users/example.txt", strings.NewReader("too many bytes")); !errors.Is(err, storage.ErrFileTooLarge) {
		t.Fatalf("oversized replacement returned %v", err)
	}
	file, err := disk.Open("users/example.txt")
	if err != nil {
		t.Fatal(err)
	}
	content, readErr := io.ReadAll(file)
	_ = file.Close()
	if readErr != nil || string(content) != "saved" {
		t.Fatalf("failed write changed the previous data: %v", readErr)
	}
	entries, err := os.ReadDir(filepath.Join(directory, "users"))
	if err != nil || len(entries) != 1 {
		t.Fatalf("temporary file was retained: %v", err)
	}
	if _, err := disk.Open("../outside"); err == nil {
		t.Fatal("accepted a path outside the disk")
	}
}

// TestLocalListOmitsPendingWrites verifies inventory visibility before and after publication.
func TestLocalListOmitsPendingWrites(t *testing.T) {
	ctx := context.Background()
	disk, err := storage.OpenLocal(t.TempDir(), 128)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	if err := disk.Put("exports/ready.json", strings.NewReader("ready")); err != nil {
		t.Fatal(err)
	}
	observations := 0
	source := observeRead{reader: strings.NewReader("next"), observe: func() {
		for entry, err := range disk.List(ctx, "exports", true) {
			if err != nil {
				t.Fatal(err)
			}
			if entry.Path != "exports/ready.json" {
				t.Fatalf("unpublished content is visible in the listing: %s", entry.Path)
			}
			observations++
		}
	}}
	if _, err := disk.Write(ctx, "exports/next.json", &source); err != nil {
		t.Fatal(err)
	}
	if observations != 1 {
		t.Fatalf("observed %d committed entries during the write", observations)
	}
	observations = 0
	for _, err := range disk.List(ctx, "exports", true) {
		if err != nil {
			t.Fatal(err)
		}
		observations++
	}
	if observations != 2 {
		t.Fatalf("observed %d committed entries after publication", observations)
	}
}

// observeRead observes the disk once after the writer has opened its staging file.
type observeRead struct {
	reader  io.Reader
	observe func()
}

// Read runs the observation before forwarding the first read.
func (source *observeRead) Read(target []byte) (int, error) {
	if source.observe != nil {
		source.observe()
		source.observe = nil
	}
	return source.reader.Read(target)
}
