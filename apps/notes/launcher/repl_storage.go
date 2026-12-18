package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/storage"
)

// storageRequest describes a trusted storage operation from the Notes console.
type storageRequest struct {
	Disk      string `json:"disk"`
	Operation string `json:"operation"`
	Path      string `json:"path"`
	To        string `json:"to"`
	Deep      bool   `json:"deep"`
	MaxBytes  *int64 `json:"maxBytes"`
}

const consoleStorageListLimit = 1000

// storageListEntry is the console projection of metadata supplied by a disk listing.
type storageListEntry struct {
	Path           string `json:"path"`
	Directory      bool   `json:"directory"`
	Size           *int64 `json:"size,omitempty"`
	LastModifiedMS *int64 `json:"lastModifiedMs,omitempty"`
	MIMEType       string `json:"mimeType,omitempty"`
}

// storageListing retains a bounded prefix and reports whether more entries were available.
type storageListing struct {
	Entries   []storageListEntry `json:"entries"`
	Truncated bool               `json:"truncated"`
}

// consoleDisks prepares the same attachment registry without opening a default disk.
func consoleDisks(openS3 S3Factory) (*storage.Disks, func() error, error) {
	limit, err := notes.ParseAttachmentByteLimit(os.Getenv("DB3_NOTES_ATTACHMENT_MAX_BYTES"))
	if err != nil {
		return nil, nil, err
	}
	return attachmentDisks(openS3, limit)
}

// useNotesStorage resolves the disk through the same host configuration as the web role.
// The separate deletion command accepts any named disk with a deletion result.
func useNotesStorage(ctx context.Context, disks *storage.Disks, data json.RawMessage, deleteOnly bool) (any, error) {
	request, err := decodeStorageRequest(data)
	if err != nil {
		return nil, err
	}
	if deleteOnly {
		disk, err := disks.FileDeleter(request.Disk)
		if err != nil {
			return nil, err
		}
		return disk.DeleteFile(ctx, request.Path)
	}
	selected, err := disks.FileDisk(request.Disk)
	if err != nil {
		return nil, err
	}
	disk, ok := selected.(*storage.Local)
	if !ok {
		return nil, storage.ErrUnavailableCapability
	}
	switch request.Operation {
	case "list":
		result, err := listStorageFiles(ctx, disk, request.Path, request.Deep, 0)
		return result.Entries, err
	case "stat":
		return inspectLocalFile(ctx, disk, request.Path)
	case "exists":
		return disk.Exists(ctx, request.Path)
	case "read":
		if request.MaxBytes == nil {
			return nil, errors.New("maxBytes is required for a buffered storage read")
		}
		return storage.ReadString(ctx, disk, request.Path, *request.MaxBytes)
	case "copy":
		return nil, disk.Copy(ctx, request.Path, request.To)
	case "move":
		return nil, disk.Move(ctx, request.Path, request.To)
	case "delete":
		return disk.DeleteFile(ctx, request.Path)
	default:
		return nil, fmt.Errorf("unknown Notes storage operation %q", request.Operation)
	}
}

// decodeStorageRequest reads the named disk selected by a trusted console request.
func decodeStorageRequest(data json.RawMessage) (storageRequest, error) {
	var request storageRequest
	if err := json.Unmarshal(data, &request); err != nil || request.Disk == "" {
		return storageRequest{}, errors.New("a named Notes storage disk is required")
	}
	return request, nil
}

// listNamedStorage resolves a configured disk and previews its listing in the Notes console.
func listNamedStorage(ctx context.Context, disks *storage.Disks, data json.RawMessage) (any, error) {
	request, err := decodeStorageRequest(data)
	if err != nil {
		return nil, err
	}
	disk, err := disks.FileDisk(request.Disk)
	if err != nil {
		return nil, err
	}
	return listStorageFiles(ctx, disk, request.Path, request.Deep, consoleStorageListLimit)
}

// listStorageFiles projects a lazy listing without opening any of its files.
// A zero limit preserves the original local console operation.
func listStorageFiles(ctx context.Context, disk storage.FileDisk, folder string, deep bool, limit int) (storageListing, error) {
	result := storageListing{Entries: []storageListEntry{}}
	for file, err := range disk.List(ctx, folder, deep) {
		if err != nil {
			return storageListing{}, err
		}
		if limit > 0 && len(result.Entries) == limit {
			result.Truncated = true
			break
		}
		row := storageListEntry{Path: file.Path, Directory: file.Directory, MIMEType: file.ContentType}
		if size, known := file.ByteSize(); known {
			row.Size = &size
		}
		if !file.LastModified.IsZero() {
			stamp := file.LastModified.UnixMilli()
			row.LastModifiedMS = &stamp
		}
		result.Entries = append(result.Entries, row)
	}
	return result, nil
}

// inspectLocalFile returns metadata and the trusted host path of a committed file.
func inspectLocalFile(ctx context.Context, disk *storage.Local, name string) (any, error) {
	info, err := disk.Stat(ctx, name)
	if err != nil {
		return nil, err
	}
	absolute, err := disk.Path(name)
	if err != nil {
		return nil, err
	}
	url, err := disk.URL(name)
	if err != nil && !errors.Is(err, storage.ErrUnavailableCapability) {
		return nil, err
	}
	return struct {
		Size         int64  `json:"size"`
		ContentType  string `json:"contentType"`
		LastModified string `json:"lastModified"`
		LocalPath    string `json:"localPath"`
		URL          string `json:"url"`
	}{info.Size, info.ContentType, info.LastModified.UTC().Format(time.RFC3339Nano), absolute, url}, nil
}
