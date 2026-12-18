package auth

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

// IdentityModelOptions declares app-owned account fields and an optional initializer for new people.
type IdentityModelOptions struct {
	// Table names the account relation selected before the first Auth migration.
	// An empty name selects DefaultIdentityTable.
	Table string
	// Fields extends the canonical account with application-owned fields.
	Fields []db.Field
	// BeforeCreate initializes trusted values on a new account before it is saved.
	BeforeCreate func(context.Context, User, *db.Record) error
}

// IdentityModel composes application fields with the account owned by Auth.
type IdentityModel struct {
	model        *db.Model
	table        string
	relation     string
	beforeCreate func(context.Context, User, *db.Record) error
}

// DefineIdentityModel validates the Auth table and composes its fields with those owned by the app.
func DefineIdentityModel(options IdentityModelOptions) (*IdentityModel, error) {
	table := options.Table
	if table == "" {
		table = DefaultIdentityTable
	}
	model, err := db.DefineModel(db.ModelOptions{
		Table:   table,
		Primary: "id",
		Fields: append([]db.Field{
			db.ULID("id", "id", false),
			db.Text("name", db.TextOptions{Required: true, Max: 120}),
			db.Email("email", "email"),
			db.Timestamp("emailVerifiedAt", "email_verified_at", false, db.ManualTime),
			db.Text("avatarUrl", db.TextOptions{Column: "avatar_url", Max: 2048}),
		}, options.Fields...),
		LabelFields: []string{"name"},
	})
	if err != nil {
		return nil, err
	}
	definition, err := model.Schema()
	if err != nil {
		return nil, err
	}
	for _, column := range definition.Columns {
		if strings.EqualFold(column.Name, "password_hash") {
			return nil, errors.New("the identity model cannot own the Auth credential column")
		}
	}
	return &IdentityModel{model: model, table: table, relation: authRelation(table), beforeCreate: options.BeforeCreate}, nil
}

// Table returns the validated relation name for foreign keys and dependent services.
func (model *IdentityModel) Table() string { return model.table }

// WithIdentityModel makes a configured copy of the Auth service for the application's account model.
func (service *Service) WithIdentityModel(model *IdentityModel) (*Service, error) {
	if model == nil || model.model == nil {
		return nil, errors.New("authentication requires a defined identity model")
	}
	configured := *service
	configured.identities = model
	return configured.WithPersistenceTables(service.persistence.tables)
}

// IdentityRecord loads the configured account model for a trusted, already scoped account ID.
func (service *Service) IdentityRecord(ctx context.Context, id string) (*db.Record, error) {
	if service.identities == nil {
		return nil, errors.New("no application identity model is configured")
	}
	if !db.ValidID(id) {
		return nil, sql.ErrNoRows
	}
	return service.identities.model.Query(service.pool).Where("id", id).First(ctx)
}

// createIdentity inserts the account and its initial credential inside the caller's registration transaction.
// Proof enrollment and session issuance then commit with the new account.
func (service *Service) createIdentity(ctx context.Context, tx *sql.Tx, user User, passwordHash string) error {
	if !service.ownsPasswordProvider() || passwordHash == "" {
		return service.insertIdentity(ctx, tx, user, passwordHash)
	}
	if err := service.insertIdentity(ctx, tx, user, ""); err != nil {
		return err
	}
	_, err := service.writePasswordCredential(ctx, tx, user, passwordHash)
	return err
}

// insertIdentity saves the canonical account through its configured field model.
func (service *Service) insertIdentity(ctx context.Context, tx *sql.Tx, user User, passwordHash string) error {
	if service.identities == nil {
		_, err := tx.ExecContext(ctx, "INSERT INTO "+service.identityRelation()+` (id,name,email,password_hash,email_verified_at,avatar_url)
			VALUES (?,?,?,?,?,?)`, user.ID, user.Name, user.Email, passwordHash,
			verifiedTime(&user.EmailVerifiedAt), optionalText(user.AvatarURL))
		return accountInsertError(err)
	}
	record, err := service.identities.model.New(tx)
	if err != nil {
		return err
	}
	if service.identities.beforeCreate != nil {
		if err := service.identities.beforeCreate(ctx, user, record); err != nil {
			return err
		}
	}
	var emailVerifiedAt any
	if !user.EmailVerifiedAt.IsZero() {
		emailVerifiedAt = user.EmailVerifiedAt
	}
	var avatar any
	if user.AvatarURL != "" {
		avatar = user.AvatarURL
	}
	fields := []struct {
		name  string
		value any
	}{
		{"id", user.ID}, {"name", user.Name}, {"email", user.Email},
		{"emailVerifiedAt", emailVerifiedAt}, {"avatarUrl", avatar},
	}
	for _, field := range fields {
		if err := record.Set(field.name, field.value); err != nil {
			return err
		}
	}
	if err := record.Save(ctx); err != nil {
		return accountInsertError(err)
	}
	if passwordHash == "" {
		return nil
	}
	_, err = tx.ExecContext(ctx, "UPDATE "+service.identityRelation()+" SET password_hash=? WHERE id=?", passwordHash, user.ID)
	return err
}

// accountInsertError maps a competing identity insert to the normal duplicate email outcome.
func accountInsertError(err error) error {
	var duplicate *mysql.MySQLError
	if errors.As(err, &duplicate) && duplicate.Number == 1062 {
		return ErrEmailTaken
	}
	return err
}
