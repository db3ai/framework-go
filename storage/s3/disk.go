package s3

import (
	"bufio"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/url"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/db3ai/framework-go/storage"
)

// ErrFileTooLarge reports a stream rejected before publishing the object.
var ErrFileTooLarge = errors.New("file exceeds the S3 disk write limit")

// ErrProvider reports an unsuccessful or unconfirmed operation in the configured bucket.
var ErrProvider = errors.New("S3 storage operation failed")

// Disk binds S3 operations to one bucket and key prefix.
type Disk struct {
	client     *awss3.Client
	bucket     string
	prefix     string
	publicBase string
	maxBytes   int64
	spoolDir   string
}

// FileInfo is the shared metadata returned by a HEAD request.
type FileInfo = storage.FileInfo

var _ storage.FileDisk = (*Disk)(nil)
var _ storage.FileDeleter = (*Disk)(nil)
var _ storage.OptionWriter = (*Disk)(nil)

// Read opens a private object stream. The caller consumes or closes the reader.
func (disk *Disk) Read(ctx context.Context, name string) (io.ReadCloser, error) {
	key, err := disk.key(name)
	if err != nil {
		return nil, err
	}
	return disk.readKey(ctx, key)
}

// ReadStored opens an exact key from trusted retained metadata without applying aliases.
func (disk *Disk) ReadStored(ctx context.Context, name string) (io.ReadCloser, error) {
	if !validPath(name) {
		return nil, fs.ErrInvalid
	}
	return disk.readKey(ctx, disk.scopedKey(name))
}

// readKey opens a stream for an already validated bucket key.
func (disk *Disk) readKey(ctx context.Context, key string) (io.ReadCloser, error) {
	output, err := disk.client.GetObject(ctx, &awss3.GetObjectInput{Bucket: &disk.bucket, Key: &key})
	if err != nil {
		return nil, providerError(err)
	}
	return output.Body, nil
}

// Write streams an object with the bucket's default ACL and inferred MIME type.
func (disk *Disk) Write(ctx context.Context, name string, input io.Reader) (int64, error) {
	return disk.WriteWithOptions(ctx, name, input, storage.PutOptions{})
}

// WriteWithOptions applies MIME metadata and any explicit ACL to a new object.
// Small inputs use PutObject. Larger inputs stage one seekable part at a time.
func (disk *Disk) WriteWithOptions(ctx context.Context, name string, input io.Reader, options storage.PutOptions) (int64, error) {
	name, err := storage.NormalizePath(name, false)
	if err != nil {
		return 0, err
	}
	key := disk.scopedKey(name)
	if input == nil || !options.Visibility.Valid() || strings.ContainsAny(options.MIMEType, "\r\n") {
		return 0, fs.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	staging, err := os.CreateTemp(disk.spoolDir, "db3-s3-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(staging.Name())
	defer staging.Close()
	source := bufio.NewReader(io.LimitReader(contextReader{ctx, input}, disk.maxBytes+1))
	size, err := stagePart(staging, source)
	if err != nil {
		return 0, err
	}
	if size > disk.maxBytes {
		return 0, ErrFileTooLarge
	}
	_, peek := source.Peek(1)
	if peek != nil && !errors.Is(peek, io.EOF) {
		return 0, peek
	}
	if peek == nil && size == disk.maxBytes {
		return 0, ErrFileTooLarge
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	contentType := options.MIMEType
	if contentType == "" {
		contentType = storage.MIMETypeFromPath(name)
	}
	var acl types.ObjectCannedACL
	switch options.Visibility {
	case storage.VisibilityPrivate:
		acl = types.ObjectCannedACLPrivate
	case storage.VisibilityPublic:
		acl = types.ObjectCannedACLPublicRead
	}
	if peek == nil {
		return disk.writeParts(ctx, key, contentType, acl, staging, source, size)
	}
	_, err = disk.client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket: &disk.bucket, Key: &key, Body: io.NewSectionReader(staging, 0, size),
		ContentLength: &size, ContentType: &contentType, ACL: acl,
	})
	if err != nil {
		return 0, providerError(err)
	}
	return size, nil
}

// Stat describes a stored file without reading its contents.
func (disk *Disk) Stat(ctx context.Context, name string) (FileInfo, error) {
	name, err := storage.NormalizePath(name, false)
	if err != nil {
		return FileInfo{}, err
	}
	key := disk.scopedKey(name)
	output, err := disk.client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: &disk.bucket, Key: &key})
	if err != nil {
		return FileInfo{}, providerError(err)
	}
	if output.ContentLength == nil || *output.ContentLength < 0 {
		return FileInfo{}, ErrProvider
	}
	contentType := aws.ToString(output.ContentType)
	if contentType == "" {
		contentType = storage.MIMETypeFromPath(name)
	}
	return FileInfo{
		Path: name, Size: *output.ContentLength, ContentType: contentType,
		LastModified: aws.ToTime(output.LastModified),
	}, nil
}

// Exists reports a missing object as false and preserves other provider errors.
func (disk *Disk) Exists(ctx context.Context, name string) (bool, error) {
	_, err := disk.Stat(ctx, name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// Remove deletes one key. A missing object is already removed.
func (disk *Disk) Remove(ctx context.Context, name string) error {
	key, err := disk.key(name)
	if err != nil {
		return err
	}
	return disk.removeKey(ctx, key)
}

// DeleteFile reports presence at HEAD after S3 acknowledges deletion of the same key.
// It requests deletion even when HEAD reports absence.
func (disk *Disk) DeleteFile(ctx context.Context, name string) (bool, error) {
	key, err := disk.key(name)
	if err != nil {
		return false, err
	}
	_, err = disk.client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: &disk.bucket, Key: &key})
	existed := err == nil
	if err != nil {
		if cause := providerError(err); !errors.Is(cause, fs.ErrNotExist) {
			return false, cause
		}
	}
	if err := disk.deleteKey(ctx, key); err != nil {
		return false, err
	}
	return existed, nil
}

// RemoveStored retires an exact disk-relative key supplied by trusted retained metadata.
func (disk *Disk) RemoveStored(ctx context.Context, name string) error {
	if !validPath(name) {
		return fs.ErrInvalid
	}
	return disk.removeKey(ctx, disk.scopedKey(name))
}

// removeKey deletes an already validated bucket key, including on repeated cleanup.
func (disk *Disk) removeKey(ctx context.Context, key string) error {
	err := disk.deleteKey(ctx, key)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// deleteKey requires the provider to acknowledge deletion of an already validated bucket key.
func (disk *Disk) deleteKey(ctx context.Context, key string) error {
	_, err := disk.client.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: &disk.bucket, Key: &key})
	if err != nil {
		return providerError(err)
	}
	return nil
}

// Copy waits for a successful S3 copy acknowledgement, including its XML body.
func (disk *Disk) Copy(ctx context.Context, from, to string) error {
	source, err := disk.key(from)
	if err != nil {
		return err
	}
	destination, err := disk.key(to)
	if err != nil {
		return err
	}
	return disk.copyKeys(ctx, source, destination)
}

// copyKeys submits fully scoped keys and requires a successful copy acknowledgement.
func (disk *Disk) copyKeys(ctx context.Context, source, destination string) error {
	// CopySource uses an encoded object key, including literal plus and percent bytes.
	copySource := url.PathEscape(disk.bucket + "/" + source)
	output, err := disk.client.CopyObject(ctx, &awss3.CopyObjectInput{
		Bucket: &disk.bucket, Key: &destination, CopySource: &copySource,
	})
	if err != nil {
		return providerError(err)
	}
	completed := output.CopyObjectResult
	if completed == nil || strings.TrimSpace(aws.ToString(completed.ETag)) == "" || completed.LastModified == nil {
		return ErrProvider
	}
	return nil
}

// Move copies before removing the source. Callers coordinate concurrent writes to both keys.
func (disk *Disk) Move(ctx context.Context, from, to string) error {
	source, err := disk.key(from)
	if err != nil {
		return err
	}
	destination, err := disk.key(to)
	if err != nil {
		return err
	}
	if source == destination {
		_, err := disk.Stat(ctx, from)
		return err
	}
	if err := disk.copyKeys(ctx, source, destination); err != nil {
		return err
	}
	return disk.removeKey(ctx, source)
}

// URL returns the configured delivery address with the encoded disk prefix and key.
func (disk *Disk) URL(name string) (string, error) {
	key, err := disk.key(name)
	if err != nil {
		return "", err
	}
	escaped := (&url.URL{Path: "/" + key}).EscapedPath()
	return strings.Replace(disk.publicBase, "{uri}", escaped[1:], 1), nil
}

// key scopes a canonical relative path to this disk's configured prefix.
func (disk *Disk) key(name string) (string, error) {
	name, err := storage.NormalizePath(name, false)
	if err != nil {
		return "", err
	}
	return disk.scopedKey(name), nil
}

// scopedKey applies the configured provider prefix to a previously validated relative key.
func (disk *Disk) scopedKey(name string) string {
	if disk.prefix == "" {
		return name
	}
	return disk.prefix + "/" + name
}

type contextReader struct {
	ctx    context.Context
	source io.Reader
}

// Read checks cancellation before consuming another chunk from the source.
func (reader contextReader) Read(bytes []byte) (int, error) {
	if err := reader.ctx.Err(); err != nil {
		return 0, err
	}
	return reader.source.Read(bytes)
}

type providerFailure struct{ cause error }

// Error supplies a safe category while trusted callers can inspect the cause.
func (failure providerFailure) Error() string { return ErrProvider.Error() }

// Is allows callers to recognize a provider failure without matching error strings.
func (failure providerFailure) Is(target error) bool { return target == ErrProvider }

// Unwrap retains the provider diagnostic for authorized inspection.
func (failure providerFailure) Unwrap() error { return failure.cause }

// providerError preserves cancellation and missing-object semantics without exposing provider messages.
func providerError(err error) error {
	var response *smithyhttp.ResponseError
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.As(err, &response) && response.HTTPStatusCode() == 404:
		return fs.ErrNotExist
	default:
		return providerFailure{cause: err}
	}
}
