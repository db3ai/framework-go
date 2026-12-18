package media

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"time"

	"github.com/db3ai/framework-go/storage"
)

// ImageReconstructor decodes and re-encodes a complete raster in its original format.
type ImageReconstructor func(context.Context, []byte, string) ([]byte, error)

// ReconstructedImageOptions selects the target disk and browser placement for a new image.
type ReconstructedImageOptions struct {
	PlacementOptions
	// Disk defaults to the media manager's write disk.
	Disk string
	// Visibility defaults to private even when the image has a browser placement.
	Visibility storage.Visibility
}

type imageAdmission struct {
	pending chan struct{}
	active  chan struct{}
}

// prepareImageAdmission shares the same bounded CPU lane across image generation and reconstruction.
func (manager *Manager) prepareImageAdmission() {
	if manager.imageAdmission == nil {
		manager.imageAdmission = &imageAdmission{pending: make(chan struct{}, 34), active: make(chan struct{}, 2)}
	}
}

// WithImageReconstructor configures canonical uploads without changing raw file operations.
func (manager *Manager) WithImageReconstructor(reconstruct ImageReconstructor) *Manager {
	configured := *manager
	configured.prepareImageAdmission()
	configured.reconstructor = reconstruct
	return &configured
}

// ReconstructibleImageType identifies the data formats supported by the canonical upload contract.
func ReconstructibleImageType(mimeType string) bool {
	return mimeType == "image/gif" || variantSource(mimeType)
}

// StoreReconstructedImage fully decodes an image before admitting any file or writing durable bytes.
// The original file's bytes and metadata are never supplied to storage.
func (manager *Manager) StoreReconstructedImage(ctx context.Context, library Library, name, mimeType string, input io.Reader, maxBytes int64) (File, error) {
	data, err := manager.reconstructImage(ctx, mimeType, input, maxBytes)
	if err != nil {
		return File{}, err
	}
	return manager.Store(ctx, library, name, mimeType, bytes.NewReader(data))
}

// StoreReconstructedVisibleImage reconstructs the complete image and publishes one numbered placement.
// A rejected placement releases its staged object. An uncertain commit retains its recovery record.
func (manager *Manager) StoreReconstructedVisibleImage(ctx context.Context, library Library, name, mimeType string, input io.Reader, maxBytes int64, options ReconstructedImageOptions) (File, Item, error) {
	segments, err := placementSegments(options.FolderPath)
	if err != nil || !validItemMeta(options.Meta) {
		return File{}, Item{}, ErrInvalidPlacement
	}
	name, err = placementName(name, "")
	if err != nil {
		return File{}, Item{}, err
	}
	displayName, err := placementName(options.Name, name)
	if err != nil {
		return File{}, Item{}, err
	}
	data, err := manager.reconstructImage(ctx, mimeType, input, maxBytes)
	if err != nil {
		return File{}, Item{}, err
	}
	file, err := manager.writePending(ctx, library, name, mimeType, bytes.NewReader(data), StoreOptions{Disk: options.Disk, Visibility: options.Visibility})
	if err != nil {
		return File{}, Item{}, err
	}
	item, err := manager.publishImagePlacement(ctx, library, file, segments, displayName, options)
	if err != nil {
		return File{}, Item{}, err
	}
	return file, item, nil
}

// publishImagePlacement makes a ready image and its item visible in one SQL commit.
func (manager *Manager) publishImagePlacement(ctx context.Context, library Library, file File, segments []string, name string, options ReconstructedImageOptions) (item Item, err error) {
	commitAttempted := false
	defer func() {
		if err != nil && !commitAttempted {
			// Rollback releases SQL locks before the disk cleanup runs.
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			err = errors.Join(err, manager.DiscardPending(cleanup, library, file.ID))
		}
	}()
	// A rejected placement must leave the staged file unreadable and release its path.
	tx, err := manager.pool.BeginTx(ctx, nil)
	if err != nil {
		return Item{}, err
	}
	defer tx.Rollback()
	if err := lockMediaLibrary(ctx, tx, library); err != nil {
		return Item{}, err
	}
	item, err = insertFilePlacement(ctx, tx, library, file.ID, segments, name, options.Meta)
	if err != nil {
		return Item{}, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE db3_go_media_files SET size=?,status='ready'
		WHERE id=? AND library_id=? AND status='pending'`, file.Size, file.ID, library.id)
	if err != nil {
		return Item{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return Item{}, err
	}
	if count != 1 {
		return Item{}, sql.ErrNoRows
	}
	commitAttempted = true
	return item, tx.Commit()
}

// reconstructImage shares bounded codec admission between ordinary and browser-visible media writes.
func (manager *Manager) reconstructImage(ctx context.Context, mimeType string, input io.Reader, maxBytes int64) ([]byte, error) {
	if manager.reconstructor == nil || !ReconstructibleImageType(mimeType) || input == nil || maxBytes < 1 {
		return nil, ErrImageFormat
	}
	lanes := manager.imageAdmission
	select {
	case lanes.pending <- struct{}{}:
	default:
		return nil, ErrImageBusy
	}
	defer func() { <-lanes.pending }()
	select {
	case lanes.active <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	maxBytes = min(maxBytes, MaxImageVariantBytes)
	source, err := io.ReadAll(io.LimitReader(input, maxBytes+1))
	if err != nil || len(source) == 0 || int64(len(source)) > maxBytes {
		<-lanes.active
		switch {
		case err != nil:
			return nil, err
		case int64(len(source)) > maxBytes:
			return nil, storage.ErrFileTooLarge
		default:
			return nil, ErrImageFormat
		}
	}
	processing, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		defer func() { <-lanes.active }()
		defer func() {
			if recover() != nil {
				done <- result{err: ErrImageFormat}
			}
		}()
		output, err := manager.reconstructor(processing, source, mimeType)
		done <- result{output, err}
	}()
	select {
	case <-processing.Done():
		return nil, processing.Err()
	case output := <-done:
		if err := processing.Err(); err != nil {
			return nil, err
		}
		if output.err != nil {
			return nil, output.err
		}
		if len(output.data) == 0 || len(output.data) > MaxImageVariantBytes {
			return nil, ErrImageFormat
		}
		return output.data, nil
	}
}
