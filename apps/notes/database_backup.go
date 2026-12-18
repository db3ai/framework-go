package notes

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

var databaseBackupJob = queue.JobType{Name: "demo.database-backup", Version: 1}
var backupDatabaseName = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_-]{0,63}$`)

// backupManifest records the request binding and integrity of the committed SQL file.
type backupManifest struct {
	Version   int    `json:"version"`
	ID        string `json:"id"`
	CreatedAt string `json:"createdAt"`
	Trigger   string `json:"trigger"`
	Database  string `json:"database"`
	Path      string `json:"path"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
}

// databaseBackupWorker runs the app-owned database backup policy on the ordinary SQL worker.
func databaseBackupWorker(work *queue.Queue, env map[string]string) queue.LeaseHandler {
	service := &db.DatabaseBackup{}
	if directory, options := env["DB3_NOTES_BACKUP_DIR"], env["DB3_NOTES_BACKUP_CLIENT_FILE"]; directory != "" && options != "" {
		service.SetBackupHandler(func(ctx context.Context, metadata map[string]any) (any, error) {
			return backupNotes(ctx, work.Database(), directory, options, metadata)
		})
	}
	return (queue.Worker{
		Queue: work, LeaseFor: 2 * time.Minute, RetryAfter: time.Second,
		Handlers: map[queue.JobType]queue.Handler{databaseBackupJob: func(ctx context.Context, job queue.Job) error {
			var metadata map[string]any
			if err := json.Unmarshal(job.Payload, &metadata); err != nil || metadata == nil {
				return &queue.TerminalError{Reason: "invalid Notes database backup request"}
			}
			_, err := service.Backup(ctx, metadata)
			if errors.Is(err, db.ErrBackupNotConfigured) {
				return &queue.TerminalError{Reason: err.Error()}
			}
			return err
		}},
	}).LeaseHandler()
}

// backupNotes validates durable metadata, uses the active schema and publishes a committed archive.
func backupNotes(ctx context.Context, pool *sql.DB, directory, options string, metadata map[string]any) (backupManifest, error) {
	id, _ := metadata["backupId"].(string)
	created, _ := metadata["createdAt"].(string)
	trigger, _ := metadata["trigger"].(string)
	const format = "2006-01-02T15:04:05.000Z"
	stamp, dateErr := time.Parse(format, created)
	if !db.ValidID(id) || dateErr != nil || stamp.Format(format) != created || (trigger != "manual" && trigger != "schedule") {
		return backupManifest{}, &queue.TerminalError{Reason: "invalid Notes database backup request"}
	}
	var schema string
	if err := pool.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil {
		return backupManifest{}, err
	}
	if !backupDatabaseName.MatchString(schema) {
		return backupManifest{}, &queue.TerminalError{Reason: "invalid Notes database name for backup"}
	}
	manifest := backupManifest{Version: 1, ID: id, CreatedAt: created, Trigger: trigger, Database: schema, Path: id + "/database.sql"}
	return publishNotesBackup(ctx, directory, options, manifest)
}

// publishNotesBackup makes the dump and manifest visible together and never replaces a completed request.
func publishNotesBackup(ctx context.Context, directory, options string, manifest backupManifest) (backupManifest, error) {
	target := filepath.Join(directory, manifest.ID)
	previous, err := readNotesBackup(target, manifest)
	if !errors.Is(err, os.ErrNotExist) {
		return previous, err
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return backupManifest{}, err
	}
	stage, err := os.MkdirTemp(directory, ".pending-")
	if err != nil {
		return backupManifest{}, err
	}
	defer os.RemoveAll(stage)
	output := filepath.Join(stage, "database.sql")
	if err := writeNotesDump(ctx, options, manifest.Database, output); err != nil {
		return backupManifest{}, err
	}
	manifest.Size, manifest.SHA256, err = notesDumpDigest(output)
	if err != nil || manifest.Size == 0 {
		return backupManifest{}, errors.New("could not verify the Notes database dump")
	}
	data, err := json.Marshal(manifest)
	if err != nil {
		return backupManifest{}, err
	}
	if err := os.WriteFile(filepath.Join(stage, "manifest.json"), data, 0600); err != nil {
		return backupManifest{}, err
	}
	if err := ctx.Err(); err != nil {
		return backupManifest{}, err
	}
	if err := os.Rename(stage, target); err != nil {
		if winner, readErr := readNotesBackup(target, manifest); !errors.Is(readErr, os.ErrNotExist) {
			return winner, readErr
		}
		return backupManifest{}, err
	}
	return manifest, nil
}

// writeNotesDump runs the MariaDB client as an argument vector and sends SQL only to a private file.
func writeNotesDump(ctx context.Context, options, schema, output string) error {
	file, err := os.OpenFile(output, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	command := exec.CommandContext(ctx, "mariadb-dump", "--defaults-file="+options, "--single-transaction", "--quick",
		"--skip-lock-tables", "--no-tablespaces", "--hex-blob", "--default-character-set=utf8mb4", schema)
	command.Stdout = file
	if err := errors.Join(command.Run(), file.Close()); err != nil {
		return errors.New("could not create the Notes database dump")
	}
	return nil
}

// readNotesBackup verifies an already published archive before acknowledging a replay.
func readNotesBackup(target string, expected backupManifest) (backupManifest, error) {
	data, err := os.ReadFile(filepath.Join(target, "manifest.json"))
	if err != nil {
		return backupManifest{}, err
	}
	var manifest backupManifest
	if json.Unmarshal(data, &manifest) != nil || manifest.Version != expected.Version ||
		manifest.ID != expected.ID || manifest.CreatedAt != expected.CreatedAt || manifest.Trigger != expected.Trigger ||
		manifest.Database != expected.Database || manifest.Path != expected.Path {
		return backupManifest{}, &queue.TerminalError{Reason: "Notes backup ID is already bound to a different request"}
	}
	size, digest, err := notesDumpDigest(filepath.Join(target, "database.sql"))
	if err != nil || size == 0 || size != manifest.Size || digest != manifest.SHA256 {
		return backupManifest{}, &queue.TerminalError{Reason: "the completed Notes backup failed verification"}
	}
	return manifest, nil
}

// notesDumpDigest hashes the archive with bounded memory.
func notesDumpDigest(path string) (int64, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	return size, hex.EncodeToString(hash.Sum(nil)), err
}
