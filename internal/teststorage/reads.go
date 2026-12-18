package teststorage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/db3ai/framework-go/storage"
)

// CheckReads exercises the same byte and text representations on local and remote disks.
func CheckReads(t *testing.T, ctx context.Context, disk storage.Disk, remote bool) {
	t.Helper()
	var fixture struct {
		Version         int
		InvalidEncoding string
		Files           []struct {
			Path, Text string
			Chunks     [][]byte
			Encodings  map[string]string
		}
		Remote struct {
			Stream, Overflow, Truncated, Prefix string
			ReportedBytes, MaxBytes             int64
		}
	}
	raw, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "storage-reads-v1.json"))
	require(t, err)
	require(t, json.Unmarshal(raw, &fixture))
	if fixture.Version != 1 || len(fixture.Files) == 0 {
		t.Fatal("incomplete storage read fixture")
	}
	for _, sample := range fixture.Files {
		var want []byte
		for _, chunk := range sample.Chunks {
			want = append(want, chunk...)
		}
		_, err := disk.Write(ctx, sample.Path, bytes.NewReader(want))
		require(t, err)
		limit := int64(len(want))
		got, err := storage.ReadBytes(ctx, disk, sample.Path, limit)
		require(t, err)
		if !bytes.Equal(got, want) {
			t.Fatalf("binary read changed %s: got %x, want %x", sample.Path, got, want)
		}
		text, err := storage.ReadString(ctx, disk, sample.Path, limit)
		require(t, err)
		if text != sample.Text {
			t.Fatalf("text read changed %s: got %q, want %q", sample.Path, text, sample.Text)
		}
		for encoding, expected := range sample.Encodings {
			text, err := storage.ReadText(ctx, disk, sample.Path, limit, encoding)
			require(t, err)
			if text != expected {
				t.Fatalf("%s read changed %s: got %q, want %q", encoding, sample.Path, text, expected)
			}
		}
		if limit > 0 {
			if data, err := storage.ReadBytes(ctx, disk, sample.Path, limit-1); data != nil || !errors.Is(err, storage.ErrReadLimit) {
				t.Fatalf("overflow on %s returned %x, %v", sample.Path, data, err)
			}
			if _, err := storage.ReadText(ctx, disk, sample.Path, limit, fixture.InvalidEncoding); !errors.Is(err, fs.ErrInvalid) {
				t.Fatalf("invalid encoding for %s returned %v", sample.Path, err)
			}
		}
		require(t, disk.Remove(ctx, sample.Path))
	}
	if !remote {
		return
	}
	reader, err := disk.Read(ctx, fixture.Remote.Stream)
	require(t, err)
	prefix := make([]byte, len(fixture.Remote.Prefix))
	_, err = io.ReadFull(reader, prefix)
	require(t, errors.Join(err, reader.Close()))
	if string(prefix) != fixture.Remote.Prefix {
		t.Fatalf("stream prefix differs: %q", prefix)
	}
	if data, err := storage.ReadBytes(ctx, disk, fixture.Remote.Overflow, fixture.Remote.MaxBytes); data != nil || !errors.Is(err, storage.ErrReadLimit) {
		t.Fatalf("unfinished oversized response returned %x, %v", data, err)
	}
	if data, err := storage.ReadBytes(ctx, disk, fixture.Remote.Truncated, fixture.Remote.ReportedBytes); data != nil || err == nil {
		t.Fatalf("truncated provider response returned %x, %v", data, err)
	}
}
