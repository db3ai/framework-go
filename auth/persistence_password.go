package auth

import (
	"context"
	"database/sql"
	"errors"

	"github.com/db3ai/framework-go/db"
)

// readPasswordAccount reads the credential for an ID or email predicate supplied by Auth.
// Locking reads acquire the account before its provider row, as credential writers do.
func (service *Service) readPasswordAccount(ctx context.Context, reader passwordAccountReader, predicate, value string, lock bool) (User, string, error) {
	columns := userColumns
	if !service.ownsPasswordProvider() {
		columns += ",password_hash"
	}
	query := "SELECT " + columns + " FROM " + service.identityRelation() + " WHERE " + predicate
	if lock {
		query += " FOR UPDATE"
	}
	row := reader.QueryRowContext(ctx, query, value)
	if !service.ownsPasswordProvider() {
		var hash string
		user, err := scanUser(row, &hash)
		return user, hash, err
	}
	user, err := scanUser(row)
	if err != nil {
		return User{}, "", err
	}
	hash, err := service.readPasswordHash(ctx, reader, user.ID, lock)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return user, hash, err
}

// readPasswordHash resolves the credential from the store selected when Auth was configured.
func (service *Service) readPasswordHash(ctx context.Context, reader passwordAccountReader, userID string, lock bool) (string, error) {
	query := "SELECT password_hash FROM " + service.identityRelation() + " WHERE id=?"
	if service.ownsPasswordProvider() {
		query = "SELECT password_hash FROM " + authRelation(service.persistence.tables.Providers) +
			" WHERE user_id=? AND provider='password'"
	}
	if lock {
		query += " FOR UPDATE"
	}
	var hash sql.NullString
	err := reader.QueryRowContext(ctx, query, userID).Scan(&hash)
	return hash.String, err
}

// writePasswordCredential creates or replaces the provider under the caller's account lock.
func (service *Service) writePasswordCredential(ctx context.Context, tx *sql.Tx, user User, hash string) (string, error) {
	if !service.ownsPasswordProvider() {
		_, err := tx.ExecContext(ctx, "UPDATE "+service.identityRelation()+" SET password_hash=? WHERE id=?", hash, user.ID)
		return user.ID, err
	}
	table := authRelation(service.persistence.tables.Providers)
	var id string
	err := tx.QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE user_id=? AND provider='password' FOR UPDATE", user.ID).Scan(&id)
	if service.providerRecords != nil && (err == nil || errors.Is(err, sql.ErrNoRows)) {
		return service.writeModeledPassword(ctx, tx, user, id, hash)
	}
	if errors.Is(err, sql.ErrNoRows) {
		id, err = db.NewID()
		if err != nil {
			return "", err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO "+table+` (id,user_id,provider,subject,email,label,password_hash)
			VALUES (?,?,'password',?,?,?,?)`, id, user.ID, []byte(user.Email), user.Email, passwordLabel, hash)
		return id, err
	}
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, "UPDATE "+table+` SET subject=?,email=?,password_hash=?
		WHERE id=? AND user_id=? AND provider='password'`, []byte(user.Email), user.Email, hash, id, user.ID)
	return id, err
}
