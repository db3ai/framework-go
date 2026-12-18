// The S3-enabled Notes executable pairs the reusable launcher with the opt-in adapter.
package main

import (
	"encoding/json"
	"errors"
	"log"
	"os"

	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/apps/notes/launcher"
	"github.com/db3ai/framework-go/storage"
	"github.com/db3ai/framework-go/storage/s3"
)

// main runs the regular Notes entry point with an additional bucket provider.
func main() {
	if err := launcher.Run(openS3); err != nil {
		log.Fatal(err)
	}
}

// openS3 binds a Cloud bucket configuration to the same upload limit as local Notes.
func openS3(raw json.RawMessage) (storage.Disk, error) {
	var config s3.Config
	if err := json.Unmarshal(raw, &config); err != nil {
		return nil, errors.New("invalid S3 disk configuration")
	}
	limit, err := notes.ParseAttachmentByteLimit(os.Getenv("DB3_NOTES_ATTACHMENT_MAX_BYTES"))
	if err != nil {
		return nil, err
	}
	return s3.Open(config, s3.Options{MaxBytes: limit, SpoolDir: os.Getenv("DB3_NOTES_S3_SPOOL")})
}
