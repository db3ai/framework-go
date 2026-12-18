package s3

import (
	"context"
	"iter"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/db3ai/framework-go/storage"
)

// Entry describes a file or a child directory in a disk-relative listing.
type Entry = storage.Entry

// RemoveDirectory deletes only keys below a nonempty prefix, one listing page at a time.
func (disk *Disk) RemoveDirectory(ctx context.Context, folder string) error {
	folder, err := storage.NormalizePath(folder, false)
	if err != nil {
		return err
	}
	for entry, err := range disk.List(ctx, folder, true) {
		if err != nil {
			return err
		}
		if !entry.Directory {
			if err := disk.RemoveStored(ctx, entry.Path); err != nil {
				return err
			}
		}
	}
	return nil
}

// List reads bounded S3 pages only as the caller consumes them. An empty folder
// selects the disk root. A shallow listing includes immediate child directories.
func (disk *Disk) List(ctx context.Context, folder string, deep bool) iter.Seq2[Entry, error] {
	return func(yield func(Entry, error) bool) {
		prefix, err := disk.listPrefix(folder)
		if err != nil {
			yield(Entry{}, err)
			return
		}
		input := awss3.ListObjectsV2Input{
			Bucket: &disk.bucket, Prefix: &prefix, MaxKeys: aws.Int32(256),
		}
		if !deep {
			input.Delimiter = aws.String("/")
		}
		for {
			page, err := disk.client.ListObjectsV2(ctx, &input)
			if err != nil {
				yield(Entry{}, providerError(err))
				return
			}
			if !disk.emitPage(page, prefix, yield) {
				return
			}
			if !aws.ToBool(page.IsTruncated) {
				return
			}
			next := aws.ToString(page.NextContinuationToken)
			if next == "" || next == aws.ToString(input.ContinuationToken) {
				yield(Entry{}, ErrProvider)
				return
			}
			input.ContinuationToken = &next
		}
	}
}

// listPrefix ensures S3 limits its result to the requested disk subdirectory.
func (disk *Disk) listPrefix(folder string) (string, error) {
	folder, err := storage.NormalizePath(folder, true)
	if err != nil {
		return "", err
	}
	if folder == "" {
		if disk.prefix == "" {
			return "", nil
		}
		return disk.prefix + "/", nil
	}
	return disk.scopedKey(folder) + "/", nil
}

// emitPage exposes only entries inside the requested scope and stops immediately when the caller exits.
func (disk *Disk) emitPage(page *awss3.ListObjectsV2Output, requested string, yield func(Entry, error) bool) bool {
	for _, object := range page.Contents {
		key := aws.ToString(object.Key)
		directory := strings.HasSuffix(key, "/")
		path, ok := disk.listPath(strings.TrimSuffix(key, "/"), requested)
		if !ok {
			continue
		}
		entry := Entry{Path: path, Directory: directory}
		if !directory {
			entry.Size = aws.ToInt64(object.Size)
			if entry.Size < 0 {
				continue
			}
			entry.SizeKnown = true
			entry.LastModified = aws.ToTime(object.LastModified)
		}
		if !yield(entry, nil) {
			return false
		}
	}
	for _, directory := range page.CommonPrefixes {
		path, ok := disk.listPath(strings.TrimSuffix(aws.ToString(directory.Prefix), "/"), requested)
		if ok && !yield(Entry{Path: path, Directory: true}, nil) {
			return false
		}
	}
	return true
}

// listPath strips the configured prefix only after checking the requested directory boundary.
func (disk *Disk) listPath(key, requested string) (string, bool) {
	if !strings.HasPrefix(key, requested) {
		return "", false
	}
	if disk.prefix != "" {
		key = strings.TrimPrefix(key, disk.prefix+"/")
	}
	return key, validPath(key)
}
