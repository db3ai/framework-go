package media

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"io/fs"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/db3ai/framework-go/storage"
)

// MaxImageVariantWidth is the largest accepted browser width in pixels.
const MaxImageVariantWidth = 4096

// MaxImageVariantBytes bounds compressed input and cached output per native render.
const MaxImageVariantBytes = 32 << 20

var ErrImageWidth = errors.New("image width must be an integer between 1 and 4096")
var ErrImageFormat = errors.New("the managed image cannot be rendered")
var ErrImageBusy = errors.New("image rendering capacity is temporarily unavailable")

// ImageVariantWidth parses the first width value. Other query fields do not affect the preview.
// A query without a width requests the original dimensions.
func ImageVariantWidth(query string) (int, error) {
	for field := range strings.SplitSeq(query, "&") {
		name, encoded, _ := strings.Cut(field, "=")
		name, err := url.QueryUnescape(name)
		if err != nil || name != "w" {
			continue
		}
		value, err := url.QueryUnescape(encoded)
		if err != nil || value == "" || value[0] == '0' || strings.IndexFunc(value, func(r rune) bool { return r < '0' || r > '9' }) != -1 {
			return 0, ErrImageWidth
		}
		width, err := strconv.Atoi(value)
		if err != nil || width > MaxImageVariantWidth {
			return 0, ErrImageWidth
		}
		return width, nil
	}
	return 0, nil
}

// ImageProcessor encodes bounded source bytes as WebP at the selected width.
// A zero width keeps the original dimensions.
type ImageProcessor func(context.Context, []byte, string, int) ([]byte, error)

// ImageVariantOptions selects the disposable disk and directory for generated copies.
// Empty values use the recorded source disk and the image-cache directory.
type ImageVariantOptions struct {
	CacheDisk   string
	CachePrefix string
}

// ImageVariant is an already authorized image reader that the caller must close.
type ImageVariant struct {
	Reader   io.ReadCloser
	MIMEType string
	Path     string
	Cached   bool
}

type variantCache struct {
	*imageAdmission
	options   ImageVariantOptions
	processor ImageProcessor
	mutex     sync.Mutex
	flights   map[string]*variantFlight
}

type variantFlight struct {
	done chan struct{}
	err  error
}

// WithImageVariants enables a bounded renderer without imposing a codec on other media consumers.
func (manager *Manager) WithImageVariants(options ImageVariantOptions, processor ImageProcessor) (*Manager, error) {
	if processor == nil {
		return nil, ErrImageFormat
	}
	if options.CachePrefix == "" {
		options.CachePrefix = "image-cache"
	}
	if !fs.ValidPath(options.CachePrefix) || options.CachePrefix == "." || strings.ContainsAny(options.CachePrefix, "\\:\x00") {
		return nil, fs.ErrInvalid
	}
	configured := *manager
	configured.prepareImageAdmission()
	configured.images = &variantCache{
		imageAdmission: configured.imageAdmission, options: options, processor: processor,
		flights: make(map[string]*variantFlight),
	}
	if options.CacheDisk != "" {
		if _, err := configured.variantDisk(options.CacheDisk); err != nil {
			return nil, err
		}
	}
	return &configured, nil
}

// RenderImage returns a private width variant from an authorized library and ready file.
// SVG and GIF use their original stream. The application owns inline delivery policy.
func (manager *Manager) RenderImage(ctx context.Context, library Library, id string, width int) (ImageVariant, error) {
	if width < 0 || width > MaxImageVariantWidth {
		return ImageVariant{}, ErrImageWidth
	}
	file, err := manager.find(ctx, library, id)
	if err != nil {
		return ImageVariant{}, err
	}
	if file.status != "ready" {
		return ImageVariant{}, sql.ErrNoRows
	}
	source, err := manager.disks.Disk(file.disk)
	if err != nil {
		return ImageVariant{}, err
	}
	mimeType := strings.ToLower(strings.TrimSpace(file.MIMEType))
	if mimeType == "image/gif" || mimeType == "image/svg+xml" {
		reader, err := source.Read(ctx, objectKey(library, id))
		return ImageVariant{Reader: reader, MIMEType: mimeType}, err
	}
	if manager.images == nil || !variantSource(mimeType) {
		return ImageVariant{}, ErrImageFormat
	}
	cache, err := manager.variantDisk(file.disk)
	if err != nil {
		return ImageVariant{}, err
	}
	name := "original.webp"
	if width != 0 {
		name = "w-" + strconv.Itoa(width) + ".webp"
	}
	key := path.Join(manager.images.folder(id), name)
	reader, err := cache.Read(ctx, key)
	if !errors.Is(err, fs.ErrNotExist) {
		return ImageVariant{Reader: reader, MIMEType: "image/webp", Path: key, Cached: err == nil}, err
	}
	diskName := manager.images.diskName(file.disk)
	cached, err := manager.images.generate(ctx, diskName+"/"+key, func() (bool, error) {
		if reader, err := cache.Read(ctx, key); !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				return false, err
			}
			return true, reader.Close()
		}
		return false, manager.writeVariant(ctx, library, file, source, cache, key, mimeType, width)
	})
	if err != nil {
		return ImageVariant{}, err
	}
	reader, err = cache.Read(ctx, key)
	return ImageVariant{Reader: reader, MIMEType: "image/webp", Path: key, Cached: cached}, err
}

// writeVariant encodes a bounded source and checks retirement on both sides of atomic publication.
func (manager *Manager) writeVariant(ctx context.Context, library Library, file storedFile, source, cache storage.Disk, key, mimeType string, width int) error {
	reader, err := source.Read(ctx, objectKey(library, file.ID))
	if err != nil {
		return err
	}
	data, readErr := io.ReadAll(io.LimitReader(reader, MaxImageVariantBytes+1))
	if err := errors.Join(readErr, reader.Close()); err != nil {
		return err
	}
	if len(data) == 0 || len(data) > MaxImageVariantBytes {
		return ErrImageFormat
	}
	result, err := manager.images.processor(ctx, data, mimeType, width)
	if err != nil {
		return err
	}
	if len(result) == 0 || len(result) > MaxImageVariantBytes {
		return ErrImageFormat
	}
	if _, err := manager.File(ctx, library, file.ID); err != nil {
		return err
	}
	if _, err := cache.Write(ctx, key, bytes.NewReader(result)); err != nil {
		return err
	}
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if _, err := manager.File(check, library, file.ID); err != nil {
		return errors.Join(err, cache.Remove(check, key))
	}
	return nil
}

// generate coalesces concurrent misses and bounds the number of queued and active encodes.
func (cache *variantCache) generate(ctx context.Context, key string, write func() (bool, error)) (bool, error) {
	cache.mutex.Lock()
	if flight := cache.flights[key]; flight != nil {
		cache.mutex.Unlock()
		select {
		case <-flight.done:
			return true, flight.err
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	select {
	case cache.pending <- struct{}{}:
	default:
		cache.mutex.Unlock()
		return false, ErrImageBusy
	}
	flight := &variantFlight{done: make(chan struct{}), err: ErrImageFormat}
	cache.flights[key] = flight
	cache.mutex.Unlock()
	defer func() {
		cache.mutex.Lock()
		delete(cache.flights, key)
		close(flight.done)
		cache.mutex.Unlock()
		<-cache.pending
	}()
	var reused bool
	select {
	case cache.active <- struct{}{}:
		defer func() { <-cache.active }()
		reused, flight.err = write()
	case <-ctx.Done():
		flight.err = ctx.Err()
	}
	return reused, flight.err
}

// variantSource identifies the raster formats understood by the framework renderer contract.
func variantSource(mimeType string) bool {
	switch mimeType {
	case "image/jpeg", "image/png", "image/webp", "image/avif":
		return true
	default:
		return false
	}
}

// variantDisk resolves the cache and verifies it can remove all variants of a retired file.
func (manager *Manager) variantDisk(sourceDisk string) (storage.Disk, error) {
	disk, err := manager.disks.Disk(manager.images.diskName(sourceDisk))
	if err != nil {
		return nil, err
	}
	if _, ok := disk.(storage.DirectoryRemover); !ok {
		return nil, errors.New("image cache disk does not support directory removal")
	}
	return disk, nil
}

// variantRemover limits cache cleanup to files that could have generated copies.
func (manager *Manager) variantRemover(file storedFile) (storage.DirectoryRemover, error) {
	if manager.images == nil || !variantSource(strings.ToLower(strings.TrimSpace(file.MIMEType))) {
		return nil, nil
	}
	disk, err := manager.disks.Disk(manager.images.diskName(file.disk))
	if err != nil {
		return nil, err
	}
	// A fallback disk without directory removal cannot have generated cached variants.
	cache, _ := disk.(storage.DirectoryRemover)
	return cache, nil
}

// diskName uses the original binding when the host has not selected an independent cache.
func (cache *variantCache) diskName(sourceDisk string) string {
	if cache.options.CacheDisk != "" {
		return cache.options.CacheDisk
	}
	return sourceDisk
}

// folder identifies only one immutable managed file inside the configured cache namespace.
func (cache *variantCache) folder(id string) string {
	return path.Join(cache.options.CachePrefix, "v1", id)
}
