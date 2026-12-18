package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
)

// VersionedItem is an owned path and one immutable file revision selected for it.
type VersionedItem struct {
	ID        string
	Path      string
	File      File
	ChangedAt time.Time
	WrittenBy *VersionOrigin
	// Source and Meta are optional app-owned attributes of the selected revision.
	Source *string
	Meta   *json.RawMessage
	// Recovered is true when this exact operation already published the selected version.
	Recovered  bool
	wasCreated bool
}

// VersionOrigin identifies the persisted conversation and root run that wrote a revision.
// The application supplies it from its trusted execution context.
type VersionOrigin struct {
	Conversation string `json:"conversation"`
	Run          string `json:"run"`
	// CallID is scoped to this root run and stays private to the write receipt.
	CallID string `json:"-"`
}

// RevisionOptions overrides the file metadata for an edit addressed by item ID.
// An empty name or MIME type and an omitted source inherit the previous head's values.
// Meta is optional app-owned JSON object data for this revision.
type RevisionOptions struct {
	Name     string
	MIMEType string
	Source   *string
	Meta     json.RawMessage
}

// VersionOptions configures a path-addressed revision and its optional trusted writer receipt.
type VersionOptions struct {
	StoreOptions
	Origin *VersionOrigin
}

// versionWrite is the target, receipt and attributes of a staged revision.
type versionWrite struct {
	path   string
	itemID string
	upload bool
	origin *VersionOrigin
	key    []byte
	source *string
	meta   json.RawMessage
}

// StoreVersion edits an existing browser file by stable ID and returns its committed revision.
// Retirement during the upload prevents the staged bytes from advancing any replacement item.
func (manager *Manager) StoreVersion(ctx context.Context, library Library, id string, input io.Reader, options RevisionOptions) (VersionedItem, error) {
	if !db.ValidID(id) || !validItemMeta(options.Meta) {
		return VersionedItem{}, ErrInvalidPlacement
	}
	current, err := manager.FindItemVersion(ctx, library, id, "")
	if err != nil {
		return VersionedItem{}, err
	}
	name, mimeType, source := current.File.Name, current.File.MIMEType, current.Source
	if options.Name != "" {
		name, err = placementName(options.Name, name)
		if err != nil {
			return VersionedItem{}, err
		}
	}
	if options.MIMEType != "" {
		mimeType = options.MIMEType
	}
	if options.Source != nil {
		if !utf8.ValidString(*options.Source) || placementUnits(*options.Source) > 120 {
			return VersionedItem{}, ErrInvalidPlacement
		}
		source = options.Source
	}
	draft, err := manager.writePending(ctx, library, name, mimeType, input, StoreOptions{})
	if err != nil {
		return VersionedItem{}, err
	}
	item, _, err := manager.publishDraftVersion(ctx, library, draft, versionWrite{itemID: id, source: source, meta: bytes.TrimSpace(options.Meta)})
	return item, err
}

// StoreItemVersion streams a private file and atomically advances the path's current revision.
// Use StoreItemVersionWithOrigin with a stable CallID to identify retries of the same write.
func (manager *Manager) StoreItemVersion(ctx context.Context, library Library, path, mimeType string, input io.Reader) (VersionedItem, bool, error) {
	return manager.StoreItemVersionWithOrigin(ctx, library, path, mimeType, input, nil)
}

// StoreItemVersionWithOrigin commits the writer's identity with the exact immutable file revision.
func (manager *Manager) StoreItemVersionWithOrigin(ctx context.Context, library Library, path, mimeType string, input io.Reader, origin *VersionOrigin) (VersionedItem, bool, error) {
	return manager.StoreItemVersionWithOptions(ctx, library, path, mimeType, input, VersionOptions{Origin: origin})
}

// StoreItemVersionWithOptions writes a revision with the selected disk, access, and writer receipt.
func (manager *Manager) StoreItemVersionWithOptions(ctx context.Context, library Library, path, mimeType string, input io.Reader, options VersionOptions) (VersionedItem, bool, error) {
	origin := options.Origin
	if origin != nil && (!db.ValidID(origin.Conversation) || !db.ValidID(origin.Run)) {
		return VersionedItem{}, false, errors.New("invalid version writer identity")
	}
	destination, name, err := versionTarget(path)
	if err != nil {
		return VersionedItem{}, false, err
	}
	key := []byte(nil)
	if origin != nil && origin.CallID != "" {
		key, err = writerKey(library, *origin)
		if err != nil {
			return VersionedItem{}, false, err
		}
		if previous, err := readWriterVersion(ctx, manager.pool, library, key, path); !errors.Is(err, sql.ErrNoRows) {
			return previous, previous.wasCreated, err
		}
	}
	draft, err := manager.writePending(ctx, library, name, mimeType, input, options.StoreOptions)
	if err != nil {
		return VersionedItem{}, false, err
	}
	write := versionWrite{path: destination, origin: origin, key: key}
	if origin != nil {
		source := "agent"
		write.source = &source
	}
	return manager.publishDraftVersion(ctx, library, draft, write)
}

// publishDraftVersion advances the selected item and cleans up a refused or superseded draft after rollback.
func (manager *Manager) publishDraftVersion(ctx context.Context, library Library, draft File, write versionWrite) (item VersionedItem, created bool, err error) {
	commitAttempted := false
	defer func() {
		if item.Recovered || (err != nil && !commitAttempted) {
			// Release the transaction before removing bytes. An uncertain commit keeps its ledger.
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			err = errors.Join(err, manager.DiscardPending(cleanup, library, draft.ID))
		}
	}()
	// Publish the placement, file readiness and receipt together while retirement cannot change the target.
	tx, err := manager.pool.BeginTx(ctx, nil)
	if err != nil {
		return VersionedItem{}, false, err
	}
	defer tx.Rollback()
	if err := lockMediaLibrary(ctx, tx, library); err != nil {
		return VersionedItem{}, false, err
	}
	if write.key != nil {
		if previous, err := readWriterVersion(ctx, tx, library, write.key, write.path); !errors.Is(err, sql.ErrNoRows) {
			return previous, previous.wasCreated, err
		}
	}
	placement, created, err := selectVersionPlacement(ctx, tx, library, write)
	if err != nil {
		return VersionedItem{}, false, err
	}
	if placement.Type != ItemFile {
		return VersionedItem{}, false, ErrFolderConflict
	}
	item = VersionedItem{ID: placement.ID, Path: placement.Path, File: draft, ChangedAt: time.Now().UTC().Truncate(time.Millisecond),
		WrittenBy: write.origin, Source: write.source}
	if len(write.meta) > 0 {
		item.Meta = &write.meta
	}
	if err := recordVersionHead(ctx, tx, library, placement, draft.ID, item.ChangedAt.UnixMilli()); err != nil {
		return VersionedItem{}, false, err
	}
	result, err := tx.ExecContext(ctx, `UPDATE db3_go_media_files SET size=?,status='ready'
		WHERE id=? AND library_id=? AND status='pending'`, draft.Size, draft.ID, library.id)
	if err != nil {
		return VersionedItem{}, false, err
	}
	if count, err := result.RowsAffected(); err != nil {
		return VersionedItem{}, false, err
	} else if count != 1 {
		return VersionedItem{}, false, sql.ErrNoRows
	}
	var conversation, run any
	if write.origin != nil {
		conversation, run = write.origin.Conversation, write.origin.Run
	}
	path := placement.Path
	if write.key != nil {
		path = write.path
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_media_item_versions
		(item_id,file_id,writer_conversation,writer_run,writer_call,writer_created,writer_path,source_label,meta_json)
		VALUES (?,?,?,?,?,?,?,?,?)`, item.ID, draft.ID, conversation, run, write.key, created, path, write.source, []byte(write.meta)); err != nil {
		return VersionedItem{}, false, err
	}
	if err := setBrowserHead(ctx, tx, library, item.ID, &draft.ID, item.ChangedAt.UnixMilli()); err != nil {
		return VersionedItem{}, false, err
	}
	commitAttempted = true
	if err := tx.Commit(); err != nil {
		return VersionedItem{}, false, err
	}
	return item, created, nil
}

// selectVersionPlacement binds an ID edit to a still-visible file or allocates the requested path.
func selectVersionPlacement(ctx context.Context, tx *sql.Tx, library Library, write versionWrite) (Item, bool, error) {
	if write.itemID != "" {
		item, err := scanItem(tx.QueryRowContext(ctx, `SELECT `+itemFields+` FROM db3_go_media_items i
			JOIN db3_go_media_files f ON f.id=i.file_id AND f.library_id=i.library_id AND f.status='ready'
			WHERE i.library_id=? AND i.id=? AND i.kind='file' FOR UPDATE`, library.id, write.itemID))
		return item, false, err
	}
	path := write.path
	if write.upload {
		separator := strings.LastIndexByte(path, '/')
		_, allocated, err := freePlacementName(ctx, tx, library, path[:separator], path[separator+1:])
		if err != nil {
			return Item{}, false, err
		}
		path = allocated
	}
	item, err := lookupItem(ctx, tx, library, path)
	if !errors.Is(err, sql.ErrNoRows) {
		return item, false, err
	}
	item, err = createVersionPlacement(ctx, tx, library, "", path, nil)
	return item, true, err
}

// recordVersionHead retains the selected identity and associates its original file with history if unowned.
func recordVersionHead(ctx context.Context, tx *sql.Tx, library Library, item Item, head string, changedAt int64) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_media_versioned_items(id,library_id,path,head,changed_at)
		VALUES(?,?,?,?,?) ON DUPLICATE KEY UPDATE head=VALUES(head),changed_at=VALUES(changed_at)`,
		item.ID, library.id, item.Path, head, changedAt); err != nil {
		return err
	}
	if item.FileID == nil {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO db3_go_media_item_versions(item_id,file_id)
		SELECT ?,f.id FROM db3_go_media_files f
		LEFT JOIN db3_go_media_item_versions v ON v.file_id=f.id
		WHERE f.id=? AND f.library_id=? AND f.status='ready' AND v.file_id IS NULL`, item.ID, *item.FileID, library.id)
	return err
}

// lockMediaLibrary serializes path allocation and version updates within one owned library.
func lockMediaLibrary(ctx context.Context, tx *sql.Tx, library Library) error {
	var id string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM db3_go_media_libraries WHERE id=? FOR UPDATE`, library.id).Scan(&id); err != nil {
		return err
	}
	return reconcileVersionPlacements(ctx, tx, library)
}

const versionedFields = `SELECT i.id,i.path,i.changed_at,f.id,f.name,f.mime_type,f.size,f.visibility,v.writer_conversation,v.writer_run,v.writer_created,v.source_label,v.meta_json`

const versionedLedger = ` FROM db3_go_media_versioned_items i
	JOIN db3_go_media_item_versions v ON v.item_id=i.id
	JOIN db3_go_media_files f ON f.id=v.file_id AND f.library_id=i.library_id AND f.status='ready'
	WHERE i.library_id=? AND i.path IS NOT NULL`

const versionedFiles = versionedFields + versionedLedger

const browserFiles = `SELECT i.id,i.path,i.changed_at,f.id,f.name,f.mime_type,f.size,f.visibility,v.writer_conversation,v.writer_run,COALESCE(v.writer_created,0),v.source_label,v.meta_json
	FROM db3_go_media_items i
	JOIN db3_go_media_files f ON f.id=i.file_id AND f.library_id=i.library_id AND f.status='ready'
	LEFT JOIN db3_go_media_item_versions v ON v.item_id=i.id AND v.file_id=f.id
	WHERE i.library_id=? AND i.kind='file'`

// RecoverItemVersion returns the exact committed write receipt within its library without reading the disk.
func (manager *Manager) RecoverItemVersion(ctx context.Context, library Library, origin VersionOrigin, path string) (VersionedItem, bool, error) {
	if _, _, err := versionTarget(path); err != nil {
		return VersionedItem{}, false, err
	}
	key, err := writerKey(library, origin)
	if err != nil {
		return VersionedItem{}, false, err
	}
	item, err := readWriterVersion(ctx, manager.pool, library, key, path)
	return item, item.wasCreated, err
}

// writerKey namespaces an opaque provider call by its trusted library, conversation and root.
func writerKey(library Library, origin VersionOrigin) ([]byte, error) {
	if !db.ValidID(origin.Conversation) || !db.ValidID(origin.Run) || origin.CallID == "" || len(origin.CallID) > 512 {
		return nil, errors.New("invalid media write receipt identity")
	}
	key := sha256.Sum256([]byte(library.id + "\x00" + origin.Conversation + "\x00" + origin.Run + "\x00" + origin.CallID))
	return key[:], nil
}

// readWriterVersion resolves a receipt and confirms that it belongs to the requested path.
func readWriterVersion(ctx context.Context, database interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, library Library, key []byte, path string) (VersionedItem, error) {
	var writtenPath sql.NullString
	item, err := scanVersionedItem(database.QueryRowContext(ctx, versionedFields+`,v.writer_path`+versionedLedger+` AND v.writer_call=?`, library.id, key), &writtenPath)
	if err != nil {
		return VersionedItem{}, err
	}
	expected := item.Path
	if writtenPath.Valid {
		expected = writtenPath.String
		path, _, err = versionTarget(path)
		if err != nil {
			return VersionedItem{}, err
		}
	}
	if expected != path {
		return VersionedItem{}, errors.New("media write receipt belongs to another path")
	}
	item.Recovered = true
	return item, nil
}

// FindItemVersion resolves a stable ID or canonical path. A specified revision must belong to that exact item.
func (manager *Manager) FindItemVersion(ctx context.Context, library Library, itemOrPath, version string) (VersionedItem, error) {
	if err := manager.prepareBrowserTree(ctx, library); err != nil {
		return VersionedItem{}, err
	}
	selector := "i.id"
	if strings.HasPrefix(itemOrPath, "/") {
		selector = "i.path"
	}
	current, err := scanVersionedItem(manager.pool.QueryRowContext(ctx, browserFiles+
		" AND "+selector+`=? AND f.id=COALESCE(NULLIF(?,''),i.file_id)`, library.id, itemOrPath, version))
	if version == "" || !errors.Is(err, sql.ErrNoRows) {
		return current, err
	}
	// The older catalog stored path spellings as binary bytes. Use the canonical
	// tree selector so historical and current lookups have the same collation.
	return scanVersionedItem(manager.pool.QueryRowContext(ctx, browserHistory+
		" AND "+selector+"=? AND f.id=?", library.id, itemOrPath, version))
}

const browserHistory = versionedFields + ` FROM db3_go_media_items i
	JOIN db3_go_media_item_versions v ON v.item_id=i.id
	JOIN db3_go_media_files f ON f.id=v.file_id AND f.library_id=i.library_id AND f.status='ready'
	WHERE i.library_id=? AND i.kind='file'`

// ListVersionedItems returns at most 200 current items, most recently changed first.
func (manager *Manager) ListVersionedItems(ctx context.Context, library Library, limit int) ([]VersionedItem, error) {
	if limit < 1 || limit > 200 {
		return nil, errors.New("invalid media item limit")
	}
	if err := manager.prepareBrowserTree(ctx, library); err != nil {
		return nil, err
	}
	rows, err := manager.pool.QueryContext(ctx, browserFiles+` ORDER BY i.changed_at DESC,i.id DESC LIMIT ?`, library.id, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []VersionedItem{}
	for rows.Next() {
		item, err := scanVersionedItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// scanVersionedItem decodes one scoped item and its selected immutable revision.
func scanVersionedItem(row interface{ Scan(...any) error }, receiptPath ...*sql.NullString) (VersionedItem, error) {
	var item VersionedItem
	var changedAt int64
	var conversation, run sql.NullString
	var meta []byte
	fields := []any{&item.ID, &item.Path, &changedAt, &item.File.ID, &item.File.Name, &item.File.MIMEType,
		&item.File.Size, &item.File.Visibility, &conversation, &run, &item.wasCreated, &item.Source, &meta}
	if len(receiptPath) == 1 {
		fields = append(fields, receiptPath[0])
	}
	err := row.Scan(fields...)
	item.ChangedAt = time.UnixMilli(changedAt).UTC()
	if conversation.Valid && run.Valid {
		item.WrittenBy = &VersionOrigin{Conversation: conversation.String, Run: run.String}
	}
	if len(meta) > 0 {
		value := json.RawMessage(meta)
		item.Meta = &value
	}
	return item, err
}

// DeleteVersionedItem hides all revisions atomically and deletes their immutable objects after commit.
// If storage fails, retry with the same item ID. A new write at the same path owns a different ID.
func (manager *Manager) DeleteVersionedItem(ctx context.Context, library Library, id string) error {
	if err := manager.retireVersionedItem(ctx, library, id); err != nil {
		return err
	}
	for {
		var fileID string
		err := manager.pool.QueryRowContext(ctx, `SELECT file_id FROM db3_go_media_item_versions WHERE item_id=? LIMIT 1`, id).Scan(&fileID)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return err
		}
		if err := manager.Delete(ctx, library, fileID); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	_, err := manager.pool.ExecContext(ctx, `DELETE FROM db3_go_media_versioned_items WHERE id=? AND library_id=? AND path IS NULL`, id, library.id)
	return err
}

// retireVersionedItem releases the active path and makes its revisions unselectable in one SQL commit.
func (manager *Manager) retireVersionedItem(ctx context.Context, library Library, id string) error {
	tx, err := manager.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockMediaLibrary(ctx, tx, library); err != nil {
		return err
	}
	var owned string
	err = tx.QueryRowContext(ctx, `SELECT id FROM db3_go_media_versioned_items WHERE id=? AND library_id=? FOR UPDATE`, id, library.id).Scan(&owned)
	if errors.Is(err, sql.ErrNoRows) {
		placement, err := scanItem(tx.QueryRowContext(ctx, `SELECT `+itemFields+` FROM db3_go_media_items i
			WHERE i.id=? AND i.library_id=? AND i.kind='file'`, id, library.id))
		if err != nil {
			return err
		}
		if placement.FileID == nil {
			return sql.ErrNoRows
		}
		if err := recordVersionHead(ctx, tx, library, placement, *placement.FileID, time.Now().UnixMilli()); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_media_files f
		JOIN db3_go_media_item_versions v ON v.file_id=f.id
		SET f.status='deleting' WHERE v.item_id=? AND f.library_id=? AND f.status='ready'`, id, library.id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_media_versioned_items SET path=NULL WHERE id=? AND library_id=?`,
		id, library.id); err != nil {
		return err
	}
	if err := removeVersionPlacement(ctx, tx, library, id); err != nil {
		return err
	}
	return tx.Commit()
}

// versionTarget normalizes the requested browser path before staging any private bytes.
func versionTarget(path string) (string, string, error) {
	if !strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") || strings.ContainsRune(path, '\\') || !validPlacementLength(path) {
		return "", "", ErrInvalidPlacement
	}
	parts := strings.Split(path, "/")
	folders := make([]string, 0, len(parts)-1)
	for _, segment := range parts[:len(parts)-1] {
		if segment != "." {
			folders = append(folders, segment)
		}
	}
	segments, err := placementSegments(strings.Join(folders, "/"))
	if err != nil {
		return "", "", err
	}
	raw := strings.TrimFunc(parts[len(parts)-1], uploadNameSpace)
	if raw == "" || raw == "." || raw == ".." {
		return "", "", ErrInvalidPlacement
	}
	name, err := placementName(raw, "")
	if err != nil {
		return "", "", err
	}
	return "/" + strings.Join(append(segments, name), "/"), name, nil
}
