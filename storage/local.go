// Package storage owns app-scoped file operations behind a capability root.
package storage

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
)

// ErrFileTooLarge means the new file exceeded the configured write limit.
var ErrFileTooLarge = errors.New("file exceeds the storage write limit")

// Local is a private file store scoped to a host-selected directory.
type Local struct {
	root     *os.Root
	path     string
	maxBytes int64
	baseURL  string
}

// OpenLocal opens an existing private directory and validates its write limit.
func OpenLocal(directory string, maxBytes int64) (*Local, error) {
	return OpenLocalWithURL(directory, maxBytes, "")
}

// OpenLocalWithURL opens a local disk and optionally configures its delivery base URL.
func OpenLocalWithURL(directory string, maxBytes int64, baseURL string) (*Local, error) {
	if directory == "" {
		return nil, fs.ErrInvalid
	}
	if maxBytes < 1 || maxBytes == 1<<63-1 {
		return nil, errors.New("storage requires a positive bounded write limit")
	}
	absolute, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(absolute)
	if err != nil {
		return nil, err
	}
	return &Local{root: root, path: absolute, maxBytes: maxBytes, baseURL: baseURL}, nil
}

// Close releases the owned directory handle.
func (disk *Local) Close() error { return disk.root.Close() }

// Open returns a file inside the private disk. The application owns access checks
// and must close the reader after sending or consuming it.
func (disk *Local) Open(name string) (*os.File, error) {
	name, err := NormalizePath(name, false)
	if err != nil {
		return nil, err
	}
	file, _, err := disk.openRegularFile(name)
	return file, err
}

// openRegularFile captures metadata from the same rooted handle that will supply the bytes.
func (disk *Local) openRegularFile(name string) (*os.File, fs.FileInfo, error) {
	file, err := disk.root.Open(name)
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, nil, fs.ErrInvalid
	}
	return file, info, nil
}

// Put streams a complete value into place. An error or excess size leaves a
// previously committed destination available.
func (disk *Local) Put(name string, input io.Reader) error {
	_, err := disk.Write(context.Background(), name, input)
	return err
}

// Write atomically commits a bounded stream and returns the committed byte count.
// Cancellation before the commit abandons the staged file.
func (disk *Local) Write(ctx context.Context, name string, input io.Reader) (int64, error) {
	return disk.WriteWithOptions(ctx, name, input, PutOptions{})
}

// WriteWithOptions publishes a complete file with owner-only or public-read file permissions.
// The permissions and HTTP exposure of the configured parent directories remain host policy.
func (disk *Local) WriteWithOptions(ctx context.Context, name string, input io.Reader, options PutOptions) (int64, error) {
	if !options.Visibility.Valid() {
		return 0, fs.ErrInvalid
	}
	name, err := NormalizePath(name, false)
	if err != nil {
		return 0, err
	}
	var permissions *fs.FileMode
	if options.Visibility == VisibilityPublic {
		public := fs.FileMode(0644)
		permissions = &public
	}
	return disk.writeFile(ctx, name, input, permissions)
}

// writeFile applies any explicit permissions to complete staged bytes before replacing a destination.
// A nil mode keeps the private creation permissions of the staging file.
func (disk *Local) writeFile(ctx context.Context, name string, input io.Reader, permissions *fs.FileMode) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	directory := path.Dir(name)
	if err := disk.root.MkdirAll(directory, 0700); err != nil {
		return 0, err
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return 0, err
	}
	temporary := path.Join(directory, ".db3-"+hex.EncodeToString(random[:]))
	file, err := disk.root.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return 0, err
	}
	defer disk.root.Remove(temporary)
	n, writeErr := io.Copy(file, io.LimitReader(contextReader{ctx, input}, disk.maxBytes+1))
	if writeErr == nil && n <= disk.maxBytes && ctx.Err() == nil && permissions != nil {
		writeErr = file.Chmod(*permissions)
	}
	closeErr := file.Close()
	if n > disk.maxBytes {
		return 0, ErrFileTooLarge
	}
	if err := errors.Join(writeErr, closeErr, ctx.Err()); err != nil {
		return 0, err
	}
	if err := disk.root.Rename(temporary, name); err != nil {
		return 0, err
	}
	return n, nil
}

// Read opens a stored stream for a live request. The caller closes the returned reader.
func (disk *Local) Read(ctx context.Context, name string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return disk.Open(name)
}

// ReadStored opens an exact disk-relative identity from trusted retained metadata.
// Call Read for application input so new requests use the portable spelling.
func (disk *Local) ReadStored(ctx context.Context, name string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validStoredLocalPath(name) {
		return nil, fs.ErrInvalid
	}
	file, _, err := disk.openRegularFile(name)
	if err != nil {
		return nil, err
	}
	return file, nil
}

// validStoredLocalPath retains Unix names and prevents filesystem aliases on Windows.
func validStoredLocalPath(name string) bool {
	if !fs.ValidPath(name) || name == "." || strings.ContainsRune(name, 0) {
		return false
	}
	if runtime.GOOS == "windows" {
		normalized, err := NormalizePath(name, false)
		return err == nil && normalized == name
	}
	return true
}

// Remove deletes a stored object within the caller's operation lifetime.
func (disk *Local) Remove(ctx context.Context, name string) error {
	_, err := disk.DeleteFile(ctx, name)
	return err
}

// RemoveDirectory removes an isolated subtree without following links outside the disk root.
func (disk *Local) RemoveDirectory(ctx context.Context, name string) error {
	name, err := NormalizePath(name, false)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return disk.root.RemoveAll(name)
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

// Read prevents another chunk from being read after the operation is cancelled.
func (input contextReader) Read(buffer []byte) (int, error) {
	if err := input.ctx.Err(); err != nil {
		return 0, err
	}
	return input.reader.Read(buffer)
}

// Delete removes a stored file. An absent file is already deleted.
func (disk *Local) Delete(name string) error {
	return disk.Remove(context.Background(), name)
}

// DeleteFile reports whether a stored file was removed.
func (disk *Local) DeleteFile(ctx context.Context, name string) (bool, error) {
	name, err := NormalizePath(name, false)
	if err != nil {
		return false, err
	}
	return disk.DeleteStored(ctx, name)
}

// DeleteStored removes an exact identity supplied by trusted retained metadata.
func (disk *Local) DeleteStored(ctx context.Context, name string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !validStoredLocalPath(name) {
		return false, fs.ErrInvalid
	}
	info, err := disk.root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, fs.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	err = disk.root.Remove(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}
