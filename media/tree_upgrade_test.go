package media

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/storage"
	"github.com/go-sql-driver/mysql"
)

// TestMediaTreeUpgrade applies the additive folder migration over an older media library.
func TestMediaTreeUpgrade(t *testing.T) {
	pool := newTreeDatabase(t)
	var fixture struct {
		Scope, LibraryKey, Filename, FileContents, FolderInput string
		Folders                                                []string
		FolderMeta                                             json.RawMessage
	}
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "media-tree-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	browserMigration := slices.IndexFunc(mediaMigrations, func(migration migrations.Migration) bool {
		return migration.ID == "20261214181000_browser_items"
	})
	if browserMigration < 0 {
		t.Fatal("media tree migration missing")
	}
	legacy := migrations.MustDefine(schema.Owner(), mediaMigrations[:browserMigration])
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, legacy); err != nil {
		t.Fatal(err)
	}
	disk, err := storage.OpenLocal(t.TempDir(), 8192)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = disk.Close() })
	manager, err := New(pool, disk)
	if err != nil {
		t.Fatal(err)
	}
	library, err := manager.LibraryFor(ctx, fixture.Scope, "owner", fixture.LibraryKey)
	if err != nil {
		t.Fatal(err)
	}
	file := seedLegacyTreeFile(t, pool, disk, library, fixture.Filename, fixture.FileContents)
	legacyPath := "/Archived/earlier.txt"
	legacyFile := seedLegacyTreeFile(t, pool, disk, library, "earlier.txt", "Legacy revision")
	legacyID, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	origin := VersionOrigin{Conversation: legacyID, Run: legacyID, CallID: "old-write"}
	key, err := writerKey(library, origin)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, `INSERT INTO db3_go_media_versioned_items(id,library_id,path,head,changed_at)
		VALUES(?,?,?,?,?)`, legacyID, library.id, legacyPath, legacyFile.ID, int64(1700012345678)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, `INSERT INTO db3_go_media_item_versions(item_id,file_id,writer_conversation,writer_run,writer_call,writer_created)
		VALUES(?,?,?,?,?,TRUE)`, legacyID, legacyFile.ID, origin.Conversation, origin.Run, key); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Check(ctx, pool, Migrations()); err != nil {
		t.Fatal(err)
	}
	legacyHead, err := manager.FindItemVersion(ctx, library, legacyPath, legacyFile.ID)
	if err != nil || legacyHead.ID != legacyID || legacyHead.File != legacyFile || legacyHead.ChangedAt.UnixMilli() != 1700012345678 {
		t.Fatalf("upgraded legacy revision: %+v, %v", legacyHead, err)
	}
	recovered, created, err := manager.RecoverItemVersion(ctx, library, origin, legacyPath)
	if err != nil || !created || !recovered.Recovered || recovered.ID != legacyID || recovered.File != legacyFile ||
		recovered.WrittenBy == nil || recovered.WrittenBy.Run != origin.Run {
		t.Fatalf("legacy receipt: %+v, %v", recovered, err)
	}
	folder, err := manager.EnsureFolder(ctx, library, fixture.FolderInput, fixture.FolderMeta)
	if err != nil || compactItemMeta(t, folder.Meta) != compactItemMeta(t, fixture.FolderMeta) {
		t.Fatalf("folder with metadata: %+v, %v", folder, err)
	}
	readBack, err := manager.EnsureFolder(ctx, library, fixture.FolderInput, json.RawMessage(`{"purpose":"replacement"}`))
	if err != nil || readBack.ID != folder.ID || compactItemMeta(t, readBack.Meta) != compactItemMeta(t, folder.Meta) {
		t.Fatalf("folder reuse: %+v, %v", readBack, err)
	}
	item, err := manager.AttachFile(ctx, library, file.ID, PlacementOptions{FolderPath: fixture.FolderInput})
	if err != nil || item.Type != ItemFile || item.FileID == nil || *item.FileID != file.ID ||
		item.ParentID == nil || *item.ParentID != folder.ID || item.Path != fixture.Folders[1]+"/"+fixture.Filename {
		t.Fatalf("placement of existing file: %+v, %v", item, err)
	}
	copyFile, copyItem, err := manager.StoreVisibleFile(ctx, library, fixture.Filename, "text/plain",
		strings.NewReader(fixture.FileContents), PlacementOptions{FolderPath: fixture.FolderInput})
	if err != nil || copyItem.FileID == nil || *copyItem.FileID != copyFile.ID || copyItem.Name != "report-2.txt" {
		t.Fatalf("visible upload: %+v, %v", copyItem, err)
	}
	if err := checkMediaTreeVersions(t, manager, library, folder, item, file); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, `UPDATE db3_go_media_versioned_items SET path=? WHERE id=?`, copyItem.Path, legacyID); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Items(ctx, library); !errors.Is(err, ErrLegacyPathConflict) {
		t.Fatalf("legacy collision should leave both catalog identities intact: %v", err)
	}
	if _, err := pool.ExecContext(ctx, `UPDATE db3_go_media_versioned_items SET path=? WHERE id=?`, legacyPath, legacyID); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.FindItemVersion(ctx, library, item.ID, file.ID); err != nil {
		t.Fatalf("prior version survived the legacy collision: %v", err)
	}
	previous, reader, err := manager.Open(ctx, library, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	bytes, err := io.ReadAll(reader)
	if err != nil || previous != file || string(bytes) != fixture.FileContents {
		t.Fatalf("existing file changed: %+v, %v", previous, err)
	}
}

// seedLegacyTreeFile writes a ready file using the schema that predates stored visibility.
func seedLegacyTreeFile(t *testing.T, pool *sql.DB, disk *storage.Local, library Library, name, content string) File {
	t.Helper()
	id, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	size, err := disk.Write(t.Context(), objectKey(library, id), strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	_, err = pool.ExecContext(t.Context(), `INSERT INTO db3_go_media_files (id,library_id,name,mime_type,size,disk_name,status)
		VALUES (?,?,?,'text/plain',?,'local','ready')`, id, library.id, name, size)
	if err != nil {
		t.Fatal(err)
	}
	return File{ID: id, Name: name, MIMEType: "text/plain", Size: size, Visibility: storage.VisibilityPrivate}
}

// checkMediaTreeVersions exercises promotion, immutable downloads and numbering against mixed catalog entries.
func checkMediaTreeVersions(t *testing.T, manager *Manager, library Library, folder, item Item, original File) error {
	t.Helper()
	ctx := t.Context()
	meta := json.RawMessage(`{"purpose":"reviewed version"}`)
	alias, err := manager.AttachFile(ctx, library, original.ID, PlacementOptions{FolderPath: folder.Path, Name: "secondary.txt", Meta: meta})
	if err != nil {
		return err
	}
	head, created, err := manager.StoreItemVersion(ctx, library, item.Path, "text/plain", strings.NewReader("Reviewed version"))
	if err != nil || created || head.ID != item.ID || head.File.ID == original.ID {
		t.Fatalf("promoted ordinary item: %+v, %v", head, err)
	}
	download, err := manager.ResolveDownload(ctx, library, item.ID)
	if err != nil || download.ItemID != item.ID || download.File != head.File || download.Pinned {
		t.Fatalf("current download: %+v, %v", download, err)
	}
	history, err := manager.DownloadVersions(ctx, library, download)
	if err != nil || len(history) != 2 || history[0].ID != head.File.ID || history[1].ID != original.ID {
		t.Fatalf("promoted history: %+v, %v", history, err)
	}
	if err := manager.DeleteVersionedItem(ctx, library, alias.ID); err != nil {
		return err
	}
	if _, err := manager.FindItemVersion(ctx, library, item.ID, original.ID); err != nil {
		t.Fatalf("removing a placement must preserve the original item's pinned revision: %v", err)
	}
	if _, err := manager.EnsureFolder(ctx, library, folder.Path+"/report-3.txt", nil); err != nil {
		return err
	}
	uploaded, err := manager.StoreUpload(ctx, library, strings.NewReader("upload"), UploadOptions{
		Name: "report.txt", Kinds: []UploadKind{UploadText}, FolderPath: folder.Path, MaxBytes: 100,
	})
	if err != nil || uploaded.Path != folder.Path+"/report-4.txt" {
		t.Fatalf("numbered upload beside versioned item, placement and folder: %+v, %v", uploaded, err)
	}
	return nil
}

// compactItemMeta compares valid metadata without column or fixture indentation.
func compactItemMeta(t *testing.T, value json.RawMessage) string {
	t.Helper()
	var meta any
	if err := json.Unmarshal(value, &meta); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// newTreeDatabase owns a unique schema on a verified local test server.
func newTreeDatabase(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" || os.Getenv("DB3_CONTRACTS_DIR") == "" {
		t.Skip("use a disposable MariaDB DSN and the shared contract fixtures")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.Net != "tcp" || !strings.HasPrefix(config.DBName, "db3_go_test_") {
		t.Fatal("a TCP db3_go_test_ database is required")
	}
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil || host != "localhost" && !net.ParseIP(host).IsLoopback() {
		t.Fatal("media tree verification requires loopback MariaDB")
	}
	config.DBName = ""
	admin, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	id, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	name := "db3_go_test_media_" + strings.ToLower(id)
	if _, err := admin.ExecContext(t.Context(), "CREATE DATABASE `"+name+"`"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP DATABASE `"+name+"`"); err != nil {
			t.Error(err)
		}
	})
	config.DBName = name
	pool, err := sql.Open("mysql", config.FormatDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	return pool
}
