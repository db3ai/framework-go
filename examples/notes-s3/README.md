# Notes with S3 storage

This executable uses the regular Notes launcher and links the optional S3
adapter. Build it from the Go edition checkout, then run it from the same
working directory as the local Notes executable.

```sh
mkdir -p bin
go -C examples/notes-s3 build -o ../../bin/db3-notes-s3 .
./bin/db3-notes-s3 -migrate
DB3_NOTES_DISK=archive ./bin/db3-notes-s3
```

Set `DB3_DATABASE_DSN` for the Notes database and provide `archive` in
`DB3_STORAGE_DISKS` with the Cloud S3 disk declaration. Keep the existing
`DB3_NOTES_FILES` mount for earlier local attachments. A private directory
in `DB3_NOTES_S3_SPOOL` overrides the temporary directory used to stage
uploads for S3.

Reapply the migration when bringing an older Go Notes database forward.
Older file rows acquire the `local` disk name. Each new attachment records
its selected disk. Keep every disk binding available under its recorded name
while it holds attachments. Run the disk-aware Go build on every Notes
instance before selecting a second upload disk.
[Go edition guide](../../README.md#choose-a-disk-for-notes-attachments)
