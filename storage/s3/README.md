# Go S3 storage adapter

This module implements the storage interface used by the Go Notes media
service. Import it in applications that use S3-compatible storage.

## Use S3-compatible storage

Read the named disk from the deployment's `DB3_STORAGE_DISKS` configuration.
It carries the bucket, endpoint, prefix, region, path-style setting and
credentials. A URL with `{uri}` expands to the encoded key including its
prefix. Application code chooses the disk name and authorizes each resource
before opening its file.

```go
import (
	"os"

	s3 "github.com/db3ai/framework-go/storage/s3"
)

disk, err := s3.OpenProvided(os.Getenv("DB3_STORAGE_DISKS"), "notes", s3.Options{
	MaxBytes: 1 << 20,
	SpoolDir: "/run/db3/upload-staging",
})
```

Handle the startup error before serving requests. Pass the resulting disk to
`app.WithAttachments(disk)` on a Notes HTTP app or to `media.New(pool, disk)`. Direct callers can
use `s3.Open` with a typed configuration and, when needed, an AWS credentials
provider. Cloud's explicit access key pair works without a credential-chain
package.

`Write` uses PutObject for small files and sequential multipart operations
for larger streams. It reuses one private staging file of up to 8 MiB
per write. Set `MaxBytes` to bound the complete input, up to 10,000 parts
of 8 MiB. The object is visible after S3 confirms completion. A source,
part or completion failure aborts the known upload ID. The adapter removes
its local staging file when the request ends. The configured spool
directory needs capacity for the application's concurrent uploads.
[S3 multipart limits](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html)

`WriteWithOptions` accepts a declared MIME type and a private or public-read
ACL. The ACL goes on PutObject or the multipart initiation request.
`Write` uses the bucket's default ACL and infers MIME type from the key.
The configured bucket must accept any explicit ACL the application requests.

`Read` returns a closable stream and `List` fetches another page as the
caller consumes entries. Register the provider with `storage.NewDisks`
and use `registry.FileDisk(name)` to access `Stat`, `List`, `Copy` and `Move`.
`Entry.ByteSize()` reports the listed file size, including zero. Modification
times come from the listing when present. Directory entries omit file metadata.

Use `registry.FileDeleter(name)` to call `DeleteFile`. The result reports
presence at HEAD after an acknowledged DELETE, even for a missing key.
`Disk.Remove` provides idempotent cleanup with one provider request.

Regular disk calls resolve portable relative paths. Use `ReadStored` or
`RemoveStored` with an exact key from authorized retained metadata.

`Move` removes the source only after S3 returns a completed copy result.
Provider failures during deletion can leave both keys present. Coordinate
concurrent writes to the same keys in the caller.
[Amazon S3 CopyObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html)

The AWS packages resolve only when building an application that imports this
module. The ordinary Go framework and Notes launcher build from the parent
module. [Shared S3 acceptance cases](../../contracts/README.md#s3-compatible-storage)

The [S3-enabled Notes launcher](../../examples/notes-s3/) shows how to select
and retain named disks with managed attachments.
