package auth

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
	"github.com/go-webauthn/webauthn/webauthn"
)

// PasskeySummary is the public account view, excluding the authenticator handle and credential key.
type PasskeySummary struct {
	ID         string  `json:"id"`
	Name       string  `json:"name"`
	Synced     bool    `json:"synced"`
	CreatedAt  string  `json:"createdAt"`
	LastUsedAt *string `json:"lastUsedAt"`
}

type passkeyRecord struct {
	id            string
	owner         string
	handle        []byte
	name          string
	credential    webauthn.Credential
	createdAt     time.Time
	lastUsedAt    sql.NullTime
	lastChallenge sql.NullInt64
}

const passkeyRecordColumns = "id, user_id, user_handle, name, credential, created_at, last_used_at, last_challenge_at"
const passkeyDateFormat = "2006-01-02T15:04:05.000Z"

// ListPasskeys returns only active, account-owned credentials in newest-first order.
func (service *Service) ListPasskeys(ctx context.Context, user User) ([]PasskeySummary, error) {
	records, err := service.passkeyRecords(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	result := make([]PasskeySummary, 0, len(records))
	for _, record := range records {
		result = append(result, record.summary())
	}
	return result, nil
}

// RenamePasskey changes the label only when the credential still belongs to the supplied account.
func (service *Service) RenamePasskey(ctx context.Context, user User, id, name string) (bool, error) {
	name = passkeyLabel(name)
	if name == "" {
		return false, ErrPasskey
	}
	result, err := service.pool.ExecContext(ctx, "UPDATE "+service.passkeyRelation()+" SET name=? WHERE id=? AND user_id=? AND removed_at IS NULL",
		name, id, user.ID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if err != nil || count != 0 {
		return count == 1, err
	}
	var exists bool
	err = service.pool.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+service.passkeyRelation()+" WHERE id=? AND user_id=? AND removed_at IS NULL AND name=?)",
		id, user.ID, name).Scan(&exists)
	return exists, err
}

// RemovePasskey makes the credential unusable and reserves its ID against re-enrollment.
func (service *Service) RemovePasskey(ctx context.Context, user User, id string) (bool, error) {
	result, err := service.pool.ExecContext(ctx, "UPDATE "+service.passkeyRelation()+" SET removed_at=UTC_TIMESTAMP(3) WHERE id=? AND user_id=? AND removed_at IS NULL",
		id, user.ID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

// savePasskey stores a verified authenticator while its unchanged owner is locked.
func (service *Service) savePasskey(ctx context.Context, owner string, handle []byte, credential webauthn.Credential, name string) (PasskeySummary, error) {
	encoded, err := json.Marshal(credential)
	if err != nil {
		return PasskeySummary{}, err
	}
	id, err := db.NewID()
	if err != nil {
		return PasskeySummary{}, err
	}
	record := passkeyRecord{id: id, owner: owner, handle: handle, name: passkeyLabel(name),
		credential: credential, createdAt: time.Now().UTC().Truncate(time.Millisecond)}
	if record.name == "" {
		record.name = passkeyProviderName(credential.Authenticator.AAGUID)
	}
	// Lock the identity before inserting so a concurrent account merge cannot orphan a newly added key.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return PasskeySummary{}, err
	}
	defer tx.Rollback()
	if _, _, err := service.lockProviderAccount(ctx, tx, owner); err != nil {
		if errors.Is(err, ErrSession) {
			return PasskeySummary{}, ErrPasskey
		}
		return PasskeySummary{}, err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+service.passkeyRelation()+
		" (id,user_id,credential_id,user_handle,credential,name,created_at) VALUES (?,?,?,?,?,?,?)",
		id, owner, credential.ID, handle, encoded, record.name, record.createdAt)
	if err != nil {
		var duplicate *mysql.MySQLError
		if errors.As(err, &duplicate) && duplicate.Number == 1062 {
			return PasskeySummary{}, ErrPasskey
		}
		return PasskeySummary{}, err
	}
	if err := tx.Commit(); err != nil {
		return PasskeySummary{}, err
	}
	return record.summary(), nil
}

// passkeyRecords loads the enrolled keys owned by the specified account.
func (service *Service) passkeyRecords(ctx context.Context, owner string) ([]passkeyRecord, error) {
	rows, err := service.pool.QueryContext(ctx, "SELECT "+passkeyRecordColumns+" FROM "+service.passkeyRelation()+
		" WHERE user_id=? AND removed_at IS NULL ORDER BY created_at DESC,id DESC", owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []passkeyRecord
	for rows.Next() {
		record, err := scanPasskey(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, record)
	}
	return result, rows.Err()
}

// passkeyRecordForCredential resolves the exact byte identifier selected by the authenticator.
func (service *Service) passkeyRecordForCredential(ctx context.Context, id []byte) (passkeyRecord, error) {
	record, err := scanPasskey(service.pool.QueryRowContext(ctx, "SELECT "+passkeyRecordColumns+" FROM "+service.passkeyRelation()+
		" WHERE credential_id=? AND removed_at IS NULL", id))
	if errors.Is(err, sql.ErrNoRows) {
		return passkeyRecord{}, ErrPasskey
	}
	return record, err
}

// scanPasskey restores the credential using the verifier's serialized public state.
func scanPasskey(row interface{ Scan(...any) error }) (passkeyRecord, error) {
	var record passkeyRecord
	var encoded []byte
	if err := row.Scan(&record.id, &record.owner, &record.handle, &record.name, &encoded,
		&record.createdAt, &record.lastUsedAt, &record.lastChallenge); err != nil {
		return passkeyRecord{}, err
	}
	if err := json.Unmarshal(encoded, &record.credential); err != nil {
		return passkeyRecord{}, err
	}
	return record, nil
}

// summary projects per-credential metadata in the shared Notes wire format.
func (record passkeyRecord) summary() PasskeySummary {
	result := PasskeySummary{ID: record.id, Name: record.name, Synced: record.credential.Flags.BackupState,
		CreatedAt: record.createdAt.UTC().Format(passkeyDateFormat)}
	if record.lastUsedAt.Valid {
		value := record.lastUsedAt.Time.UTC().Format(passkeyDateFormat)
		result.LastUsedAt = &value
	}
	return result
}

// passkeyRelation returns the validated relation selected by the application.
func (service *Service) passkeyRelation() string {
	return authRelation(service.persistence.tables.Passkeys)
}

// passkeyLabel bounds the label in UTF-16 units without splitting a character.
func passkeyLabel(name string) string {
	name = strings.TrimSpace(name)
	units := 0
	for offset, character := range name {
		units += utf16.RuneLen(character)
		if units > 120 {
			return name[:offset]
		}
	}
	return name
}

// passkeyProviderNames are display labels for known authenticator models.
var passkeyProviderNames = map[string]string{
	"fbfc3007154e4ecc8c0b6e020557d7bd": "iCloud Keychain",
	"dd4ec289e01d41c9bb8970fa845d4bf2": "iCloud Keychain",
	"ea9b8d664d014d213ce4b6b48cb575d4": "Google Password Manager",
	"adce000235bcc60a648b0b25f1f05503": "Chrome on Mac",
	"bada5566a7aa401fbd9645619a55120d": "1Password",
	"d548826e79b4db40a3d811116f7e8349": "Bitwarden",
	"531126d6e717415c93203d9aa6981239": "Dashlane",
	"08987058cdc44b81b6e130e50dcbe96":  "Windows Hello",
	"9ddd1817af5a4672a2b9e3dd95000a9":  "Windows Hello",
	"6028b017b1d44c02b4b3afcdafc96bb2": "Windows Hello",
	"53414d53554e47000000000000000000": "Samsung Pass",
}

// passkeyProviderName uses an authenticator identifier as a label only.
func passkeyProviderName(aaguid []byte) string {
	if label := passkeyProviderNames[hex.EncodeToString(aaguid)]; label != "" {
		return label
	}
	return "Passkey"
}
