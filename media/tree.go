package media

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"github.com/db3ai/framework-go/db"
)

// ErrInvalidPlacement identifies invalid folder paths, names or item metadata.
var ErrInvalidPlacement = errors.New("invalid media placement")

// ErrFolderConflict means a file occupies a required directory path.
var ErrFolderConflict = errors.New("media folder path is occupied by a file")

const (
	ItemRoot      = "root"
	ItemDirectory = "dir"
	ItemFile      = "file"
)

// Item is one browser tree entry. Its path is independent of private storage.
type Item struct {
	ID       string          `json:"id"`
	RootID   *string         `json:"rootId"`
	ParentID *string         `json:"parentId"`
	FileID   *string         `json:"fileId"`
	Type     string          `json:"type"`
	Name     string          `json:"name"`
	Path     string          `json:"path"`
	Meta     json.RawMessage `json:"meta"`
}

// PlacementOptions controls the browser location and metadata of an existing file.
type PlacementOptions struct {
	// FolderPath defaults to the library root.
	FolderPath string `json:"folderPath"`
	// Name defaults to the managed file's name.
	Name string `json:"name"`
	// Meta is optional app-owned JSON object data.
	Meta json.RawMessage `json:"meta"`
}

const itemFields = `i.id,i.root_id,i.parent_id,i.file_id,i.kind,i.name,i.path,i.meta_json`

// RootFor returns or creates the authorized library's one stable root item.
func (manager *Manager) RootFor(ctx context.Context, library Library) (Item, error) {
	return manager.EnsureFolder(ctx, library, "/", nil)
}

// EnsureFolder creates missing ancestors and returns the requested directory.
// Existing folders keep their original identities and metadata.
func (manager *Manager) EnsureFolder(ctx context.Context, library Library, path string, meta json.RawMessage) (Item, error) {
	segments, err := placementSegments(path)
	if err != nil || !validItemMeta(meta) {
		return Item{}, ErrInvalidPlacement
	}
	// Keep concurrent root and ancestor creation from claiming the same path.
	tx, err := manager.pool.BeginTx(ctx, nil)
	if err != nil {
		return Item{}, err
	}
	defer tx.Rollback()
	if err := lockMediaLibrary(ctx, tx, library); err != nil {
		return Item{}, err
	}
	item, err := ensurePlacementFolder(ctx, tx, library, segments, meta)
	if err != nil {
		return Item{}, err
	}
	if err := tx.Commit(); err != nil {
		return Item{}, err
	}
	return item, nil
}

// AttachFile creates a visible placement for an available file in the same library.
// The managed file identity and its storage location stay independent of the item.
func (manager *Manager) AttachFile(ctx context.Context, library Library, fileID string, options PlacementOptions) (Item, error) {
	segments, err := placementSegments(options.FolderPath)
	if err != nil || !validItemMeta(options.Meta) {
		return Item{}, ErrInvalidPlacement
	}
	// Allocate names under one library lock and prevent retirement from winning
	// between the ready-file check and the placement write.
	tx, err := manager.pool.BeginTx(ctx, nil)
	if err != nil {
		return Item{}, err
	}
	defer tx.Rollback()
	if err := lockMediaLibrary(ctx, tx, library); err != nil {
		return Item{}, err
	}
	var storedName string
	if err := tx.QueryRowContext(ctx, `SELECT name FROM db3_go_media_files
		WHERE id=? AND library_id=? AND status='ready' FOR UPDATE`, fileID, library.id).Scan(&storedName); err != nil {
		return Item{}, err
	}
	requested, err := placementName(options.Name, storedName)
	if err != nil {
		return Item{}, err
	}
	item, err := insertFilePlacement(ctx, tx, library, fileID, segments, requested, options.Meta)
	if err != nil {
		return Item{}, err
	}
	if err := tx.Commit(); err != nil {
		return Item{}, err
	}
	return item, nil
}

// insertFilePlacement uses the caller's library lock and preserves an existing folder tree.
func insertFilePlacement(ctx context.Context, tx *sql.Tx, library Library, fileID string, segments []string, requested string, meta json.RawMessage) (Item, error) {
	parent, err := ensurePlacementFolder(ctx, tx, library, segments, nil)
	if err != nil {
		return Item{}, err
	}
	root := parent.RootID
	if root == nil {
		root = &parent.ID
	}
	name, path, err := freePlacementName(ctx, tx, library, parent.Path, requested)
	if err != nil {
		return Item{}, err
	}
	item := Item{RootID: root, ParentID: &parent.ID, FileID: &fileID, Type: ItemFile, Name: name, Path: path, Meta: meta}
	if err := insertItem(ctx, tx, library, &item); err != nil {
		return Item{}, err
	}
	return item, nil
}

// StoreVisibleFile streams a managed file on the default disk and places it in the tree.
// If placement fails after the bytes are stored, the returned file can be attached again.
func (manager *Manager) StoreVisibleFile(ctx context.Context, library Library, name, mimeType string, input io.Reader, options PlacementOptions) (File, Item, error) {
	return manager.StoreVisibleFileWithOptions(ctx, library, name, mimeType, input, options, StoreOptions{})
}

// StoreVisibleFileWithOptions writes a managed file to the selected disk and then places it in the tree.
// If placement fails, the returned file can be attached again.
func (manager *Manager) StoreVisibleFileWithOptions(ctx context.Context, library Library, name, mimeType string, input io.Reader, options PlacementOptions, write StoreOptions) (File, Item, error) {
	if _, err := placementSegments(options.FolderPath); err != nil || !validItemMeta(options.Meta) {
		return File{}, Item{}, ErrInvalidPlacement
	}
	if _, err := placementName(options.Name, name); err != nil {
		return File{}, Item{}, err
	}
	file, err := manager.StoreWithOptions(ctx, library, name, mimeType, input, write)
	if err != nil {
		return File{}, Item{}, err
	}
	item, err := manager.AttachFile(ctx, library, file.ID, options)
	return file, item, err
}

// Items lists roots, folders and available file placements in path order within one library.
func (manager *Manager) Items(ctx context.Context, library Library) ([]Item, error) {
	if err := manager.prepareBrowserTree(ctx, library); err != nil {
		return nil, err
	}
	rows, err := manager.pool.QueryContext(ctx, `SELECT `+itemFields+` FROM db3_go_media_items i
		LEFT JOIN db3_go_media_files f ON f.id=i.file_id AND f.library_id=i.library_id
		WHERE i.library_id=? AND (i.kind<>'file' OR f.status='ready') ORDER BY i.path`, library.id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []Item{}
	for rows.Next() {
		item, err := scanItem(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// ensurePlacementFolder reads or creates the path while the library's SQL lock is held.
func ensurePlacementFolder(ctx context.Context, tx *sql.Tx, library Library, segments []string, meta json.RawMessage) (Item, error) {
	root, err := ensureDirectory(ctx, tx, library, Item{Type: ItemRoot, Name: "Root", Path: "/"})
	if err != nil {
		return Item{}, err
	}
	parent := root
	for index, segment := range segments {
		parentID := parent.ID
		item := Item{RootID: &root.ID, ParentID: &parentID, Type: ItemDirectory,
			Name: segment, Path: strings.TrimSuffix(parent.Path, "/") + "/" + segment}
		if index == len(segments)-1 {
			item.Meta = meta
		}
		parent, err = ensureDirectory(ctx, tx, library, item)
		if err != nil {
			return Item{}, err
		}
	}
	return parent, nil
}

// ensureDirectory retains the existing row or inserts the verified directory candidate.
func ensureDirectory(ctx context.Context, tx *sql.Tx, library Library, candidate Item) (Item, error) {
	item, err := lookupItem(ctx, tx, library, candidate.Path)
	if errors.Is(err, sql.ErrNoRows) {
		if err := insertItem(ctx, tx, library, &candidate); err != nil {
			return Item{}, err
		}
		return candidate, nil
	}
	if err != nil {
		return Item{}, err
	}
	if item.Type != candidate.Type {
		return Item{}, ErrFolderConflict
	}
	return item, nil
}

// lookupItem resolves a path using the browser catalog's collation and library boundary.
func lookupItem(ctx context.Context, tx *sql.Tx, library Library, path string) (Item, error) {
	return scanItem(tx.QueryRowContext(ctx, `SELECT `+itemFields+` FROM db3_go_media_items i
		WHERE i.library_id=? AND i.path=?`, library.id, path))
}

// freePlacementName tests numbered candidates using the database's actual path collation.
func freePlacementName(ctx context.Context, tx *sql.Tx, library Library, parent, requested string) (name, path string, err error) {
	for number := 1; ; number++ {
		name, err = numberedPlacementName(requested, number)
		if err != nil {
			return "", "", err
		}
		path = strings.TrimSuffix(parent, "/") + "/" + name
		if !validPlacementLength(path) {
			return "", "", ErrInvalidPlacement
		}
		var exists bool
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM db3_go_media_items WHERE library_id=? AND path=?)`, library.id, path).Scan(&exists)
		if err != nil || !exists {
			return name, path, err
		}
	}
}

// insertItem assigns a durable browser identity without changing the managed file.
func insertItem(ctx context.Context, tx *sql.Tx, library Library, item *Item) error {
	if item.ID == "" {
		id, err := db.NewID()
		if err != nil {
			return err
		}
		item.ID = id
	}
	if len(item.Meta) == 0 {
		item.Meta = json.RawMessage("null")
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO db3_go_media_items
		(id,library_id,root_id,parent_id,file_id,kind,name,path,meta_json,changed_at) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		item.ID, library.id, item.RootID, item.ParentID, item.FileID, item.Type, item.Name, item.Path, item.Meta, time.Now().UnixMilli())
	return err
}

// scanItem decodes a browser row separately from its storage binding.
func scanItem(row interface{ Scan(...any) error }) (Item, error) {
	var item Item
	var meta []byte
	err := row.Scan(&item.ID, &item.RootID, &item.ParentID, &item.FileID, &item.Type, &item.Name, &item.Path, &meta)
	if err != nil {
		return Item{}, err
	}
	if meta == nil {
		meta = []byte("null")
	}
	item.Meta = json.RawMessage(meta)
	return item, nil
}
