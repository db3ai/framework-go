package storage

import (
	"context"
	"errors"
	"io"
	"iter"
	"maps"
	"regexp"
	"slices"
	"sync"
	"time"
)

// Disk streams objects under a host-owned storage root. Remove is idempotent
// for an absent object.
type Disk interface {
	Write(context.Context, string, io.Reader) (int64, error)
	Read(context.Context, string) (io.ReadCloser, error)
	Remove(context.Context, string) error
}

// Visibility expresses the intended access of a new object. The zero value uses the disk default.
type Visibility string

const (
	// VisibilityPrivate requests an object readable through the configured disk credentials.
	VisibilityPrivate Visibility = "private"
	// VisibilityPublic requests public file permissions or a public-read object ACL.
	VisibilityPublic Visibility = "public"
)

// Valid reports whether the value is omitted or expresses a supported access setting.
func (visibility Visibility) Valid() bool {
	return visibility == "" || visibility == VisibilityPrivate || visibility == VisibilityPublic
}

// PutOptions supplies provider metadata for a new write. The disk may infer an omitted MIME type.
type PutOptions struct {
	MIMEType   string
	Visibility Visibility
}

// OptionWriter lets a disk accept write metadata without changing existing Disk implementations.
type OptionWriter interface {
	WriteWithOptions(context.Context, string, io.Reader, PutOptions) (int64, error)
}

// FileDisk exposes file operations implemented by the local and object storage providers.
type FileDisk interface {
	Disk
	// Stat reads metadata without downloading the file.
	Stat(context.Context, string) (FileInfo, error)
	// Exists reports absence separately from a provider failure.
	Exists(context.Context, string) (bool, error)
	// List lazily enumerates a disk-relative directory or the root when its name is empty.
	List(context.Context, string, bool) iter.Seq2[Entry, error]
	// Copy publishes a destination and retains the source.
	Copy(context.Context, string, string) error
	// Move publishes a destination and retires the source.
	Move(context.Context, string, string) error
	// URL returns a configured delivery address without granting access to the file.
	URL(string) (string, error)
}

// FileDeleter reports whether a file was present before a confirmed deletion.
// Use Disk.Remove when the application needs only idempotent cleanup.
type FileDeleter interface {
	DeleteFile(context.Context, string) (bool, error)
}

// FileInfo describes a stored file without opening its contents.
type FileInfo struct {
	Path         string
	Size         int64
	ContentType  string
	LastModified time.Time
}

// Entry is a disk-relative file or directory. Listings include metadata supplied by the provider.
type Entry struct {
	Path      string
	Directory bool
	// SizeKnown distinguishes an observed zero-byte file from an omitted size.
	SizeKnown    bool
	Size         int64
	LastModified time.Time
	ContentType  string
}

// ByteSize reports the listed byte count when available without inspecting the file.
// Older custom drivers can still supply a positive Size without setting SizeKnown.
func (entry Entry) ByteSize() (int64, bool) {
	return entry.Size, !entry.Directory && (entry.SizeKnown || entry.Size > 0)
}

// DirectoryRemover removes the objects below a nonempty disk-relative directory.
// Image caches use this capability to retire all variants of one managed file.
type DirectoryRemover interface {
	RemoveDirectory(context.Context, string) error
}

// ErrUnknownDisk means a disk identity is missing from the host configuration.
var ErrUnknownDisk = errors.New("the requested storage disk is not configured")

// ErrUnavailableCapability means a configured disk cannot perform the requested operation.
var ErrUnavailableCapability = errors.New("storage capability is unavailable")

var diskName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,119}$`)

// Disks resolves named instances and configured providers. The host owns disk lifetimes.
type Disks struct {
	defaultName  string
	declarations map[string]*diskDeclaration
	local        *diskDeclaration
	mu           sync.RWMutex
	disks        map[string]Disk
	drivers      map[string]DiskFactory
}

// NewDisks validates disk names and the default binding before accepting writes.
func NewDisks(defaultName string, configured map[string]Disk) (*Disks, error) {
	disks := make(map[string]Disk, len(configured))
	for name, disk := range configured {
		if !diskName.MatchString(name) || disk == nil {
			return nil, errors.New("invalid storage disk configuration")
		}
		disks[name] = disk
	}
	if _, ok := disks[defaultName]; !ok {
		return nil, ErrUnknownDisk
	}
	return &Disks{defaultName: defaultName, disks: disks}, nil
}

// DefaultName identifies the disk for new writes without an explicit choice.
func (registry *Disks) DefaultName() string { return registry.defaultName }

// DiskNames returns known names in order without opening any provider.
func (registry *Disks) DiskNames() []string {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	names := map[string]struct{}{registry.defaultName: {}}
	for name := range registry.declarations {
		names[name] = struct{}{}
	}
	for name := range registry.disks {
		names[name] = struct{}{}
	}
	return sortDiskNames(slices.Collect(maps.Keys(names)))
}

// FileDisk resolves a named disk with metadata, listing, copy, move and URL operations.
func (registry *Disks) FileDisk(name string) (FileDisk, error) {
	disk, err := registry.Disk(name)
	if err != nil {
		return nil, err
	}
	files, ok := disk.(FileDisk)
	if !ok {
		return nil, ErrUnavailableCapability
	}
	return files, nil
}

// FileDeleter resolves a named disk that reports whether a confirmed deletion found a file.
func (registry *Disks) FileDeleter(name string) (FileDeleter, error) {
	disk, err := registry.Disk(name)
	if err != nil {
		return nil, err
	}
	deleter, ok := disk.(FileDeleter)
	if !ok {
		return nil, ErrUnavailableCapability
	}
	return deleter, nil
}
