package storage

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"iter"
	"net/url"
	"path"
	"path/filepath"
	"sort"
	"strings"
)

var _ FileDisk = (*Local)(nil)

// Stat returns metadata for a regular file scoped to this disk.
func (disk *Local) Stat(ctx context.Context, name string) (FileInfo, error) {
	name, err := NormalizePath(name, false)
	if err != nil {
		return FileInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return FileInfo{}, err
	}
	info, err := disk.root.Stat(name)
	if err != nil {
		return FileInfo{}, err
	}
	if !info.Mode().IsRegular() {
		return FileInfo{}, fs.ErrNotExist
	}
	return FileInfo{Path: name, Size: info.Size(), ContentType: MIMETypeFromPath(name), LastModified: info.ModTime()}, nil
}

// MIMETypeFromPath uses the shared extension map independently of the host MIME database.
func MIMETypeFromPath(name string) string {
	base := path.Base(name)
	extension := path.Ext(base)
	if len(extension) < 2 || len(extension) == len(base) {
		return "application/octet-stream"
	}
	key := strings.ToLower(extension[1:])
	index := sort.Search(len(localMIMETypes), func(index int) bool {
		return localMIMETypes[index].extension >= key
	})
	if index < len(localMIMETypes) && localMIMETypes[index].extension == key {
		return localMIMETypes[index].contentType
	}
	return "application/octet-stream"
}

// Exists reports absence separately from storage failures.
func (disk *Local) Exists(ctx context.Context, name string) (bool, error) {
	_, err := disk.Stat(ctx, name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// Copy preserves the source's permission bits through the disk's bounded atomic write.
func (disk *Local) Copy(ctx context.Context, from, to string) error {
	from, err := NormalizePath(from, false)
	if err != nil {
		return err
	}
	to, err = NormalizePath(to, false)
	if err != nil {
		return err
	}
	if from == to {
		_, err := disk.Stat(ctx, from)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	source, info, err := disk.openRegularFile(from)
	if err != nil {
		return err
	}
	defer source.Close()
	permissions := info.Mode().Perm()
	_, err = disk.writeFile(ctx, to, source, &permissions)
	return err
}

// Move publishes a regular file by renaming it inside this disk and creates target parents as needed.
func (disk *Local) Move(ctx context.Context, from, to string) error {
	from, err := NormalizePath(from, false)
	if err != nil {
		return err
	}
	to, err = NormalizePath(to, false)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := disk.root.Lstat(from)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fs.ErrInvalid
	}
	if from == to {
		return nil
	}
	if err := disk.root.MkdirAll(path.Dir(to), 0700); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return disk.root.Rename(from, to)
}

// List reads files and directories under folder by demand, closing open directories on early exit.
// An empty folder selects the disk root.
func (disk *Local) List(ctx context.Context, folder string, deep bool) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		prefix, err := NormalizePath(folder, true)
		if err != nil {
			yield(Entry{}, err)
			return
		}
		if prefix == "" {
			prefix = "."
		}
		_, err = disk.list(ctx, prefix, deep, yield)
		if err != nil {
			yield(Entry{}, err)
		}
	}
}

// list walks one directory in bounded batches. A false result stops the enclosing traversal.
func (disk *Local) list(ctx context.Context, folder string, deep bool, yield func(Entry, error) bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	directory, err := disk.root.Open(folder)
	if err != nil {
		return false, err
	}
	defer directory.Close()
	for {
		batch, readErr := directory.ReadDir(64)
		for _, child := range batch {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if stagingName(child.Name()) || (!child.IsDir() && !child.Type().IsRegular()) {
				continue
			}
			entry := Entry{Path: path.Join(folder, child.Name()), Directory: child.IsDir()}
			if !yield(entry, nil) {
				return false, nil
			}
			if deep && entry.Directory {
				more, err := disk.list(ctx, entry.Path, deep, yield)
				if err != nil || !more {
					return more, err
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return true, nil
			}
			return false, readErr
		}
	}
}

// stagingName recognizes the private random names created before an atomic write commits.
func stagingName(name string) bool {
	suffix, ok := strings.CutPrefix(name, ".db3-")
	if !ok || len(suffix) != 32 {
		return false
	}
	_, err := hex.DecodeString(suffix)
	return err == nil
}

// Path gives trusted local tools the configured absolute path for a relative key.
// Framework disk methods continue to use the captured directory handle.
func (disk *Local) Path(name string) (string, error) {
	name, err := NormalizePath(name, false)
	if err != nil {
		return "", err
	}
	return filepath.Join(disk.path, filepath.FromSlash(name)), nil
}

// URL builds a public delivery address only for disks configured with an HTTP or HTTPS base.
func (disk *Local) URL(name string) (string, error) {
	name, err := NormalizePath(name, false)
	if err != nil {
		return "", err
	}
	base, err := url.Parse(disk.baseURL)
	if err != nil || base.Hostname() == "" || base.User != nil || (base.Scheme != "http" && base.Scheme != "https") {
		return "", ErrUnavailableCapability
	}
	encoded := strings.TrimRight(base.EscapedPath(), "/") + (&url.URL{Path: "/" + name}).EscapedPath()
	base.Path = strings.TrimRight(base.Path, "/") + "/" + name
	base.RawPath = encoded
	return base.String(), nil
}
