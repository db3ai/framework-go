package notes

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"path/filepath"
	"slices"
	"strings"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/media/raster"
	"github.com/db3ai/framework-go/storage"
)

// workspaceImageTool binds picture reads to the same rooted disk as the Notes editor.
func workspaceImageTool(root string, disk *storage.Local) (ai.Tool, error) {
	directory, err := filepath.Abs(root)
	if err != nil {
		return ai.Tool{}, err
	}
	canonical, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return ai.Tool{}, err
	}
	// Resolves a workspace path and opens it through the disk capability.
	read := func(ctx context.Context, path string, maxBytes int64) ([]byte, error) {
		relative, err := relativeImagePath(directory, canonical, path)
		if err != nil {
			return nil, err
		}
		return readWorkspacePicture(ctx, disk, relative, path, maxBytes)
	}
	return ai.NewCodingImageViewer(read, renderWorkspacePicture)
}

// relativeImagePath translates a workspace absolute path without giving the reader an absolute filename.
func relativeImagePath(directory, canonical, value string) (string, error) {
	path := strings.ReplaceAll(value, "\\", "/")
	if path == "" || strings.ContainsRune(path, 0) || slices.Contains(strings.Split(path, "/"), "..") {
		return "", errors.New("Use a path inside the workspace.")
	}
	if filepath.IsAbs(path) {
		relative, err := filepath.Rel(directory, path)
		if err != nil || !filepath.IsLocal(relative) {
			relative, _ = filepath.Rel(canonical, path)
		}
		path = relative
	}
	if !filepath.IsLocal(path) || filepath.Clean(path) == "." {
		return "", errors.New("Use a path inside the workspace.")
	}
	return filepath.ToSlash(filepath.Clean(path)), nil
}

// readWorkspacePicture limits bytes even if a regular file grows after its metadata was read.
func readWorkspacePicture(ctx context.Context, disk *storage.Local, relative, display string, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := disk.Open(relative)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	unreadable := errors.New("The workspace image could not be read.")
	if err != nil {
		return nil, unreadable
	}
	defer file.Close()
	metadata, err := file.Stat()
	if err != nil {
		return nil, unreadable
	}
	if metadata.Size() > maxBytes {
		return nil, fmt.Errorf("%s is larger than %d bytes.", display, maxBytes)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, unreadable
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%s is larger than %d bytes.", display, maxBytes)
	}
	return data, ctx.Err()
}

// renderWorkspacePicture selects a raster codec from the bytes and returns a WebP preview.
func renderWorkspacePicture(ctx context.Context, data []byte, side int) (ai.CodingImagePreview, error) {
	mimeType := http.DetectContentType(data)
	if !ai.IsModelImageType(mimeType) {
		return ai.CodingImagePreview{}, media.ErrImageFormat
	}
	webp, size, err := raster.FitWebP(ctx, data, mimeType, side)
	return ai.CodingImagePreview{WebP: webp, Width: size.X, Height: size.Y}, err
}
