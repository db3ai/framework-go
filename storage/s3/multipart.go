package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const (
	multipartPartBytes = 8 << 20
	multipartPartLimit = 10_000
)

// stagePart reuses the same bounded file for each replayable part.
// The upload reads exactly the returned range, even when the final part is shorter.
func stagePart(staging *os.File, source io.Reader) (int64, error) {
	if _, err := staging.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	return io.Copy(staging, io.LimitReader(source, multipartPartBytes))
}

// writeParts publishes ordered parts after the entire source has passed the byte limit.
// An uncompleted upload is aborted with its own deadline, including on caller cancellation.
func (disk *Disk) writeParts(ctx context.Context, key, contentType string, acl types.ObjectCannedACL, staging *os.File, source io.Reader, firstSize int64) (size int64, failure error) {
	created, err := disk.client.CreateMultipartUpload(ctx, &awss3.CreateMultipartUploadInput{
		Bucket: &disk.bucket, Key: &key, ContentType: &contentType, ACL: acl,
	})
	if err != nil {
		return 0, providerError(err)
	}
	uploadID := created.UploadId
	if strings.TrimSpace(aws.ToString(uploadID)) == "" {
		return 0, ErrProvider
	}
	defer func() {
		if failure == nil {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := disk.client.AbortMultipartUpload(cleanup, &awss3.AbortMultipartUploadInput{
			Bucket: &disk.bucket, Key: &key, UploadId: uploadID,
		})
		if err != nil && !errors.Is(providerError(err), fs.ErrNotExist) {
			failure = errors.Join(failure, fmt.Errorf("S3 multipart cleanup: %w", providerError(err)))
		}
	}()
	var total int64
	partBytes := firstSize
	parts := make([]types.CompletedPart, 0, 2)
	for partBytes > 0 {
		if partBytes > disk.maxBytes-total || len(parts) >= multipartPartLimit {
			return 0, ErrFileTooLarge
		}
		number := int32(len(parts) + 1)
		part, err := disk.client.UploadPart(ctx, &awss3.UploadPartInput{
			Bucket: &disk.bucket, Key: &key, UploadId: uploadID, PartNumber: &number,
			Body: io.NewSectionReader(staging, 0, partBytes), ContentLength: &partBytes,
		})
		if err != nil {
			return 0, providerError(err)
		}
		if strings.TrimSpace(aws.ToString(part.ETag)) == "" {
			return 0, ErrProvider
		}
		parts = append(parts, types.CompletedPart{PartNumber: &number, ETag: part.ETag})
		total += partBytes
		partBytes, err = stagePart(staging, source)
		if err != nil {
			return 0, err
		}
	}
	completed, err := disk.client.CompleteMultipartUpload(ctx, &awss3.CompleteMultipartUploadInput{
		Bucket: &disk.bucket, Key: &key, UploadId: uploadID,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	})
	if err != nil {
		return 0, providerError(err)
	}
	if strings.TrimSpace(aws.ToString(completed.ETag)) == "" {
		return 0, ErrProvider
	}
	return total, nil
}
