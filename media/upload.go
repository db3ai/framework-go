package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"
)

// UploadOptions configures the accepted types, destination folder and byte limit of one private upload.
type UploadOptions struct {
	Name       string
	Kinds      []UploadKind
	FolderPath string
	MaxBytes   int64
	// Receipt binds a staged upload's server-issued ID to its one committed file.
	Receipt string
}

// UploadRefusal describes a rejected file without exposing its contents or storage details.
type UploadRefusal struct{ Message string }

// Error returns the public reason the file was refused.
func (refusal *UploadRefusal) Error() string { return refusal.Message }

// StoreUpload validates untrusted bytes and publishes a new visible item in an authorized library.
// Two uploads with the same name get independent paths, even when their writes overlap.
func (manager *Manager) StoreUpload(ctx context.Context, library Library, input io.Reader, options UploadOptions) (VersionedItem, error) {
	if input == nil || options.MaxBytes <= 0 {
		return VersionedItem{}, errors.New("upload requires a stream and positive byte limit")
	}
	if _, err := UploadAccept(options.Kinds); err != nil {
		return VersionedItem{}, err
	}
	name := uploadName(options.Name)
	kind, err := selectUploadType(name, options.Kinds)
	if err != nil {
		return VersionedItem{}, err
	}
	storedName := strings.Join(strings.FieldsFunc(name, uploadNameSpace), " ")
	destination, err := uploadDestination(options.FolderPath, storedName)
	if err != nil {
		return VersionedItem{}, err
	}
	write := versionWrite{path: destination, upload: true}
	if options.Receipt != "" {
		if !validUploadID(options.Receipt) {
			return VersionedItem{}, errors.New("invalid resumable upload receipt")
		}
		key := sha256.Sum256([]byte("db3.resumable-upload.v1\x00" + library.id + "\x00" + options.Receipt))
		write.key = key[:]
		if previous, err := readWriterVersion(ctx, manager.pool, library, write.key, destination); !errors.Is(err, sql.ErrNoRows) {
			return previous, err
		}
	}
	checked, err := checkUpload(input, kind, name, options.MaxBytes)
	if err != nil {
		return VersionedItem{}, err
	}
	if kind.image {
		data, err := manager.reconstructImage(ctx, kind.mimeType, checked, options.MaxBytes)
		if err != nil {
			var refused *UploadRefusal
			switch {
			case errors.As(err, &refused):
				return VersionedItem{}, refused
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrImageBusy):
				return VersionedItem{}, err
			default:
				return VersionedItem{}, &UploadRefusal{Message: fmt.Sprintf("%s could not be read as a %s image.", name, kind.label)}
			}
		}
		checked = bytes.NewReader(data)
	}
	draft, err := manager.writePending(ctx, library, storedName, kind.mimeType, checked, StoreOptions{})
	if err != nil {
		return VersionedItem{}, err
	}
	item, _, err := manager.publishDraftVersion(ctx, library, draft, write)
	return item, err
}

// uploadName strips separator and control characters before applying the filename length limit.
func uploadName(input string) string {
	name := strings.Map(func(character rune) rune {
		if character <= 0x1f || character == '/' || character == '\\' {
			return -1
		}
		return character
	}, input)
	name = strings.TrimFunc(name, uploadNameSpace)
	units := 0
	for index, character := range name {
		units++
		if character > 0xffff {
			units++
		}
		if units > 160 {
			return name[:index]
		}
	}
	return name
}

// uploadNameSpace matches the whitespace JS trims and collapses in a managed filename.
func uploadNameSpace(character rune) bool {
	return character == '\uFEFF' || unicode.IsSpace(character) && character != '\u0085'
}

// uploadDestination validates the app-owned folder without treating the filename as a path.
func uploadDestination(folder, name string) (string, error) {
	folder = strings.Trim(strings.TrimSpace(folder), "/")
	destination := "/" + name
	if folder != "" {
		destination = "/" + folder + destination
	}
	destination, _, err := versionTarget(destination)
	return destination, err
}

// uploadTooLarge formats the upload's public byte limit using the documented display units.
func uploadTooLarge(name string, maximum int64) *UploadRefusal {
	unit, label := int64(1), "bytes"
	if maximum >= 1<<20 {
		unit, label = 1<<20, "MB"
	} else if maximum >= 1<<10 {
		unit, label = 1<<10, "KB"
	}
	count := maximum / unit
	if maximum%unit*2 >= unit {
		count++
	}
	return &UploadRefusal{Message: fmt.Sprintf("%s is larger than %d %s.", name, count, label)}
}
