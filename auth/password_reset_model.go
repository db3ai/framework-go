package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

// PasswordResetModelOptions composes an application model for issued recovery proofs.
type PasswordResetModelOptions struct {
	// Table names the same relation selected by the app's Auth migrations.
	Table string
	// Fields adds columns owned by the application.
	Fields []db.Field
	// BeforeCreate initializes or checks application data inside the issuance transaction.
	BeforeCreate func(context.Context, *db.Record) error
}

// PasswordResetModel binds the native proof fields and the application's extensions.
type PasswordResetModel struct {
	table        string
	records      *db.Model
	beforeCreate func(context.Context, *db.Record) error
}

// DefinePasswordResetModel composes app fields with the account-bound recovery proof.
func DefinePasswordResetModel(options PasswordResetModelOptions) (*PasswordResetModel, error) {
	table := options.Table
	if table == "" {
		table = defaultPersistenceTables.PasswordResets
	}
	fields := []db.Field{
		(db.Field{
			Name: "tokenHash", Column: "token_digest",
			Bind:    func() db.BoundField { return &authDigestField{} },
			Filter:  resetDigestFilter,
			Storage: migrations.SchemaColumn{SQLType: "binary(32)"},
		}).Hidden(),
		db.ULID("userId", "user_id", false),
		db.Email("email", "email"),
		authTimestamp("expiresAt", "expires_at", true, false),
		authTimestamp("usedAt", "used_at", false, false),
		authTimestamp("createdAt", "created_at", false, false),
	}
	records, err := db.DefineModel(db.ModelOptions{
		Table: table, Primary: "tokenHash", Fields: append(fields, options.Fields...),
	})
	if err != nil {
		return nil, err
	}
	return &PasswordResetModel{table: table, records: records, beforeCreate: options.BeforeCreate}, nil
}

// resetDigestFilter binds only exact binary digests as recovery record keys.
func resetDigestFilter(input any) (driver.Value, error) {
	field := authDigestField{}
	if err := field.Set(input); err != nil {
		return nil, err
	}
	return field.value, nil
}

// WithPasswordResetModel selects the model for Auth's configured recovery relation.
func (service *Service) WithPasswordResetModel(model *PasswordResetModel) (*Service, error) {
	if model == nil || model.records == nil || model.table != service.persistence.tables.PasswordResets {
		return nil, errors.New("password reset model must use the configured Auth table")
	}
	configured := *service
	configured.passwordResetRecords = model
	return &configured, nil
}

// PasswordResetRecord reads a proof record within the host-authorized account and recovery address.
func (service *Service) PasswordResetRecord(ctx context.Context, user User, token string) (*db.Record, error) {
	if service.passwordResetRecords == nil {
		return nil, errors.New("no application password reset model is configured")
	}
	if !db.ValidID(user.ID) || len(token) != base64.RawURLEncoding.EncodedLen(32) {
		return nil, sql.ErrNoRows
	}
	digest := sha256.Sum256([]byte(token))
	return service.passwordResetRecords.records.Query(service.pool).
		Where("tokenHash", digest[:]).Where("userId", user.ID).Where("email", user.Email).First(ctx)
}

// insert persists the complete proof while the caller owns the account lock.
func (model *PasswordResetModel) insert(ctx context.Context, tx *sql.Tx, user User, digest []byte, deadline time.Time) error {
	record, err := model.records.New(tx)
	if err != nil {
		return err
	}
	for name, value := range map[string]any{
		"tokenHash": digest, "userId": user.ID, "email": user.Email, "expiresAt": deadline,
		"createdAt": time.Now().UTC(),
	} {
		if err := record.Set(name, value); err != nil {
			return err
		}
	}
	if model.beforeCreate != nil {
		if err := model.beforeCreate(ctx, record); err != nil {
			return err
		}
	}
	owner, _ := record.Value("userId")
	address, _ := record.Value("email")
	storedHash, _ := record.Value("tokenHash")
	expires, _ := record.Value("expiresAt")
	used, _ := record.Value("usedAt")
	storedDigest, _ := storedHash.([]byte)
	storedDeadline, _ := expires.(time.Time)
	if owner != user.ID || address != user.Email || !bytes.Equal(storedDigest, digest) || !storedDeadline.Equal(deadline) || used != nil {
		return errors.New("password reset behavior changed the Auth binding")
	}
	return record.Save(ctx)
}
