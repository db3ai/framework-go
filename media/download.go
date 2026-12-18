package media

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/db3ai/framework-go/internal/ulid"
)

// Download pairs a scoped file selection with its stable item identity, when one exists.
type Download struct {
	File   File
	ItemID string
	Pinned bool
}

// DownloadVersion is the public history of one immutable file in a scoped download.
type DownloadVersion struct {
	ID           string  `json:"id"`
	CreatedAt    *string `json:"createdAt"`
	Conversation *string `json:"conversation"`
	Run          *string `json:"run"`
}

// ResolveDownload selects the current item revision or the named immutable file inside one library.
func (manager *Manager) ResolveDownload(ctx context.Context, library Library, id string) (Download, error) {
	item, err := manager.FindItemVersion(ctx, library, id, "")
	if err == nil {
		return Download{File: item.File, ItemID: item.ID}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Download{}, err
	}
	item, err = scanVersionedItem(manager.pool.QueryRowContext(ctx, versionedFiles+" AND f.id=?", library.id, id))
	if err == nil {
		return Download{File: item.File, ItemID: item.ID, Pinned: true}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Download{}, err
	}
	file, err := manager.File(ctx, library, id)
	if err != nil {
		return Download{}, err
	}
	return Download{File: file, Pinned: true}, nil
}

// DownloadVersions reads the retained history in newest-first order without opening storage.
func (manager *Manager) DownloadVersions(ctx context.Context, library Library, download Download) ([]DownloadVersion, error) {
	if download.ItemID == "" {
		return []DownloadVersion{downloadVersion(download.File.ID, nil)}, nil
	}
	rows, err := manager.pool.QueryContext(ctx, browserHistory+" AND i.id=? ORDER BY f.id DESC", library.id, download.ItemID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := []DownloadVersion{}
	for rows.Next() {
		item, err := scanVersionedItem(rows)
		if err != nil {
			return nil, err
		}
		versions = append(versions, downloadVersion(item.File.ID, item.WrittenBy))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(versions) == 0 {
		return []DownloadVersion{downloadVersion(download.File.ID, nil)}, nil
	}
	return versions, nil
}

// downloadVersion projects the time recorded in the file identity and its optional writer.
func downloadVersion(id string, writer *VersionOrigin) DownloadVersion {
	version := DownloadVersion{ID: id}
	if milliseconds, ok := ulid.TimestampMillis(id); ok {
		created := time.UnixMilli(milliseconds).UTC().Format("2006-01-02T15:04:05.000Z")
		version.CreatedAt = &created
	}
	if writer != nil {
		version.Conversation, version.Run = &writer.Conversation, &writer.Run
	}
	return version
}
