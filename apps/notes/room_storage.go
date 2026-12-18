package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

// roomSchema owns the two tables also used by the TypeScript Notes release.
var roomSchema = migrations.MustDefine("apps/notes/rooms", []migrations.Migration{{
	ID: "20261212010000_collaboration", Phase: migrations.Expand, Up: []string{
		"CREATE TABLE IF NOT EXISTS collaboration_access (id CHAR(26) PRIMARY KEY, `key` VARCHAR(255) NOT NULL UNIQUE) ENGINE=InnoDB",
		"CREATE TABLE IF NOT EXISTS collaboration_rooms (id CHAR(26) PRIMARY KEY, name VARCHAR(255) NOT NULL UNIQUE, contents JSON NOT NULL) ENGINE=InnoDB",
	},
}}, migrations.RequireTable("collaboration_access", "id key"), migrations.RequireTable("collaboration_rooms", "id name contents"))

const emptyRoom = `{"strokes":[],"messages":[]}`

// roomContents keeps the durable record layout shared with TypeScript.
type roomContents struct {
	Strokes  []roomStroke `json:"strokes"`
	Messages []roomChat   `json:"messages"`
}

// openRoomRecord creates the initial empty record atomically and returns its current snapshot.
func openRoomRecord(ctx context.Context, pool *sql.DB, name string) (roomContents, error) {
	const selectContents = "SELECT contents FROM collaboration_rooms WHERE name=?"
	existing, err := decodeRoomRecord(pool.QueryRowContext(ctx, selectContents, name))
	if !errors.Is(err, sql.ErrNoRows) {
		return existing, err
	}
	id, err := db.NewID()
	if err != nil {
		return roomContents{}, err
	}
	if _, err = pool.ExecContext(ctx, `INSERT INTO collaboration_rooms(id,name,contents) VALUES(?,?,?)
		ON DUPLICATE KEY UPDATE id=id`, id, name, emptyRoom); err != nil {
		return roomContents{}, err
	}
	return decodeRoomRecord(pool.QueryRowContext(ctx, selectContents, name))
}

// decodeRoomRecord preserves persisted chat and board history as typed data.
func decodeRoomRecord(row *sql.Row) (roomContents, error) {
	var raw []byte
	var contents roomContents
	if err := row.Scan(&raw); err != nil {
		return contents, err
	}
	if err := json.Unmarshal(raw, &contents); err != nil {
		return contents, err
	}
	if contents.Strokes == nil || contents.Messages == nil || len(contents.Strokes) > 500 || len(contents.Messages) > 50 {
		return contents, errors.New("invalid stored collaboration room")
	}
	return contents, nil
}

// updateRoomRecord locks the shared row while applying an edit so concurrent native writers preserve earlier work.
// Live delivery starts only once the committed record is visible to a replacement web process.
func updateRoomRecord(ctx context.Context, pool *sql.DB, name string, edit func(*roomContents) bool) (bool, error) {
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	contents, err := decodeRoomRecord(tx.QueryRowContext(ctx, "SELECT contents FROM collaboration_rooms WHERE name=? FOR UPDATE", name))
	if err != nil || !edit(&contents) {
		return false, err
	}
	raw, err := json.Marshal(contents)
	if err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE collaboration_rooms SET contents=? WHERE name=?", raw, name); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// hasStudioGrant checks current admission immediately before a protected socket action or delivery.
func hasStudioGrant(ctx context.Context, pool *sql.DB, userID string) bool {
	var allowed int
	return pool.QueryRowContext(ctx, "SELECT 1 FROM collaboration_access WHERE `key`=?", "studio:"+userID).Scan(&allowed) == nil
}

// saveStudioGrant locks the same parent as account merge so a deleted account cannot acquire an orphan grant.
func (app *HTTP) saveStudioGrant(ctx context.Context, userID string) error {
	id, err := db.NewID()
	if err != nil {
		return err
	}
	tx, err := app.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	existing, err := app.users.ResolveRecipient(ctx, tx, userID)
	if err != nil {
		return err
	}
	if existing == "" {
		return auth.ErrSession
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO collaboration_access(id,`key`) VALUES(?,?) ON DUPLICATE KEY UPDATE id=id", id, "studio:"+existing); err != nil {
		return err
	}
	return tx.Commit()
}

// mergeStudioGrant moves the source key, retaining the destination grant if both accounts have access.
func mergeStudioGrant(ctx context.Context, tx *sql.Tx, from, into string) error {
	if _, err := tx.ExecContext(ctx, "UPDATE collaboration_access AS moving LEFT JOIN collaboration_access AS kept "+
		"ON kept.`key`=? SET moving.`key`=? WHERE moving.`key`=? AND kept.id IS NULL",
		"studio:"+into, "studio:"+into, "studio:"+from); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "DELETE FROM collaboration_access WHERE `key`=?", "studio:"+from)
	return err
}
