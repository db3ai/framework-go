package auth

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
)

const userColumns = `id, name, email,
	TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', email_verified_at), COALESCE(avatar_url, '')`

const sessionUserColumns = `users.id, users.name, users.email,
	TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', users.email_verified_at), COALESCE(users.avatar_url, '')`

// DefaultIdentityTable is the historical table selected by Auth without an app model.
const DefaultIdentityTable = "db3_go_users"

// IdentityTable returns the configured physical account table for application-owned relations.
func (service *Service) IdentityTable() string {
	if service.identities != nil {
		return service.identities.table
	}
	return DefaultIdentityTable
}

// identityRelation quotes only the trusted and validated identity table.
func (service *Service) identityRelation() string {
	if service.identities != nil {
		return service.identities.relation
	}
	return "`" + DefaultIdentityTable + "`"
}

// ResolveRecipient locks the current account inside the caller's same-database transaction.
// It returns an empty identity for a missing row and can be used by inbox and other owned writes.
func (service *Service) ResolveRecipient(ctx context.Context, tx *sql.Tx, id string) (string, error) {
	if tx == nil {
		return "", errors.New("resolving an identity requires a transaction")
	}
	var canonical string
	err := tx.QueryRowContext(ctx, "SELECT id FROM "+service.identityRelation()+" WHERE id=? FOR UPDATE", id).Scan(&canonical)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return canonical, err
}

// scanUser reads the canonical account in UTC independently of the pool's time decoding options.
func scanUser(row *sql.Row, trailing ...any) (User, error) {
	var user User
	var verified sql.NullInt64
	err := row.Scan(append([]any{&user.ID, &user.Name, &user.Email, &verified, &user.AvatarURL}, trailing...)...)
	if verified.Valid {
		user.EmailVerifiedAt = time.UnixMicro(verified.Int64).UTC()
	}
	return user, err
}

// verifiedTime binds a nullable UTC DATETIME without relying on a driver's local time zone.
func verifiedTime(value *time.Time) any {
	if value == nil || value.IsZero() {
		return nil
	}
	return value.UTC().Format("2006-01-02 15:04:05.000")
}

// FindUser resolves a trusted account ID to its current public identity for application services.
func (service *Service) FindUser(ctx context.Context, id string) (User, bool, error) {
	if !db.ValidID(id) {
		return User{}, false, nil
	}
	user, err := scanUser(service.pool.QueryRowContext(ctx, "SELECT "+userColumns+" FROM "+service.identityRelation()+" WHERE id=?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return User{}, false, nil
	}
	return user, err == nil, err
}
