package s3_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	s3 "github.com/db3ai/framework-go/storage/s3"
)

// TestSharedS3MultipartStorage verifies complete writes and recovery through the signed storage API.
func TestSharedS3MultipartStorage(t *testing.T) {
	endpoint := os.Getenv("DB3_SHARED_S3_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("run contracts/test-storage-s3.mjs for the shared S3 provider")
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "http" || parsed.Hostname() != "127.0.0.1" {
		t.Fatal("the test provider must be on local loopback")
	}
	var fixture struct {
		BudgetBytes       int64
		Success, Previous string
		Segments          []struct {
			Size int
			Byte byte
		}
		Failures []struct {
			Path, Fault string
		}
	}
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "storage-s3-multipart-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	spool := t.TempDir()
	disk, err := s3.OpenProvided(os.Getenv("DB3_STORAGE_DISKS"), "remote", s3.Options{MaxBytes: fixture.BudgetBytes, SpoolDir: spool})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var original []byte
	for _, segment := range fixture.Segments {
		original = append(original, bytes.Repeat([]byte{segment.Byte}, segment.Size)...)
	}
	if size, err := disk.Write(ctx, fixture.Success, bytes.NewReader(original)); err != nil || size != int64(len(original)) {
		t.Fatalf("successful multipart write returned %d bytes and %v", size, err)
	}
	requireBytes(t, ctx, disk, fixture.Success, original)
	if err := disk.Remove(ctx, fixture.Success); err != nil {
		t.Fatal(err)
	}
	for _, rejected := range fixture.Failures {
		if _, err := disk.Write(ctx, rejected.Path, strings.NewReader(fixture.Previous)); err != nil {
			t.Fatal(err)
		}
		var reader io.Reader = bytes.NewReader(original)
		expected := s3.ErrProvider
		if rejected.Fault == "source" {
			expected = errors.New("fixture input interrupted")
			reader = io.MultiReader(reader, iotest.ErrReader(expected))
		}
		if size, err := disk.Write(ctx, rejected.Path, reader); size != 0 || !errors.Is(err, expected) {
			t.Fatalf("%s returned %d bytes and %v, want %v", rejected.Fault, size, err, expected)
		}
		requireBytes(t, ctx, disk, rejected.Path, []byte(fixture.Previous))
		if err := disk.Remove(ctx, rejected.Path); err != nil {
			t.Fatal(err)
		}
	}
	if entries, err := os.ReadDir(spool); err != nil || len(entries) != 0 {
		t.Fatalf("multipart staging was not cleaned up: %v %v", entries, err)
	}
}
