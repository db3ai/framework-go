package media

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

// ErrLegacyPathConflict means both old catalogs claimed the same browser namespace.
// Reconciliation leaves those identities and their file histories intact.
var ErrLegacyPathConflict = errors.New("existing versioned media path conflicts with the browser tree")

const mismatchedVersionPlacements = `FROM db3_go_media_versioned_items v
	LEFT JOIN db3_go_media_items i ON i.id=v.id AND i.library_id=v.library_id
	LEFT JOIN db3_go_media_files f ON f.id=v.head AND f.library_id=v.library_id
	WHERE v.library_id=? AND (
		(v.path IS NULL AND i.id IS NOT NULL) OR
		(v.path IS NOT NULL AND (i.id IS NULL OR i.kind<>'file' OR BINARY i.path<>v.path OR NOT (i.file_id <=> f.id)))
	)`

// prepareBrowserTree reconciles older writers on demand, without locking healthy reads.
func (manager *Manager) prepareBrowserTree(ctx context.Context, library Library) error {
	var mismatched bool
	if err := manager.pool.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 `+mismatchedVersionPlacements+`)`, library.id).Scan(&mismatched); err != nil || !mismatched {
		return err
	}
	// Commit the old head and its folder ancestry together before reading the tree.
	tx, err := manager.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockMediaLibrary(ctx, tx, library); err != nil {
		return err
	}
	return tx.Commit()
}

type legacyPlacement struct {
	id        string
	path      sql.NullString
	head      sql.NullString
	changedAt int64
}

// reconcileVersionPlacements imports active legacy heads under the common library lock.
func reconcileVersionPlacements(ctx context.Context, tx *sql.Tx, library Library) error {
	rows, err := tx.QueryContext(ctx, `SELECT v.id,v.path,f.id,v.changed_at `+mismatchedVersionPlacements+` ORDER BY v.path,v.id`, library.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	var pending []legacyPlacement
	for rows.Next() {
		var row legacyPlacement
		if err := rows.Scan(&row.id, &row.path, &row.head, &row.changedAt); err != nil {
			return err
		}
		pending = append(pending, row)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, row := range pending {
		if err := reconcileVersionPlacement(ctx, tx, library, row); err != nil {
			return err
		}
	}
	return nil
}

// reconcileVersionPlacement preserves existing item IDs and rejects incompatible old path claims.
func reconcileVersionPlacement(ctx context.Context, tx *sql.Tx, library Library, row legacyPlacement) error {
	if !row.path.Valid {
		return removeVersionPlacement(ctx, tx, library, row.id)
	}
	item, err := lookupItem(ctx, tx, library, row.path.String)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var fileID *string
	if row.head.Valid {
		fileID = &row.head.String
	}
	if err == nil {
		if item.ID != row.id || item.Type != ItemFile || item.Path != row.path.String {
			return ErrLegacyPathConflict
		}
		return setBrowserHead(ctx, tx, library, row.id, fileID, row.changedAt)
	}
	item, err = createVersionPlacement(ctx, tx, library, row.id, row.path.String, fileID)
	if errors.Is(err, ErrFolderConflict) || errors.Is(err, ErrInvalidPlacement) {
		return ErrLegacyPathConflict
	}
	if err != nil {
		return err
	}
	return setBrowserHead(ctx, tx, library, item.ID, fileID, row.changedAt)
}

// createVersionPlacement creates the ancestors and a file item without renaming an exact path.
func createVersionPlacement(ctx context.Context, tx *sql.Tx, library Library, id, path string, fileID *string) (Item, error) {
	separator := strings.LastIndexByte(path, '/')
	if separator < 0 || separator == len(path)-1 {
		return Item{}, ErrInvalidPlacement
	}
	folder, name := path[:separator], path[separator+1:]
	segments, err := placementSegments(folder)
	if err != nil {
		return Item{}, err
	}
	parent, err := ensurePlacementFolder(ctx, tx, library, segments, nil)
	if err != nil {
		return Item{}, err
	}
	root := parent.RootID
	if root == nil {
		root = &parent.ID
	}
	item := Item{ID: id, RootID: root, ParentID: &parent.ID, FileID: fileID, Type: ItemFile, Name: name, Path: path}
	if err := insertItem(ctx, tx, library, &item); err != nil {
		return Item{}, err
	}
	return item, nil
}

// setBrowserHead changes the visible file pointer in the caller's version transaction.
func setBrowserHead(ctx context.Context, tx *sql.Tx, library Library, item string, file *string, changedAt int64) error {
	_, err := tx.ExecContext(ctx, `UPDATE db3_go_media_items SET file_id=?,changed_at=? WHERE library_id=? AND id=? AND kind='file'`,
		file, changedAt, library.id, item)
	return err
}

// removeVersionPlacement releases only the old item's path during retirement.
func removeVersionPlacement(ctx context.Context, tx *sql.Tx, library Library, item string) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM db3_go_media_items WHERE library_id=? AND id=? AND kind='file'`, library.id, item)
	return err
}
