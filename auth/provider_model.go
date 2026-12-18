package auth

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/passwordhash"
	"github.com/go-sql-driver/mysql"
)

// ProviderModelOptions extends the app-owned provider relation with fields and write behavior.
type ProviderModelOptions struct {
	// Table names the same app-owned relation used by Auth migrations.
	Table string
	// Fields declares the application's columns on this relation.
	Fields []db.Field
	// BeforeSave validates or initializes application values before a provider write.
	BeforeSave func(context.Context, *db.Record) error
}

// ProviderModel composes provider identifiers and credentials with the application's fields.
type ProviderModel struct {
	table      string
	records    *db.Model
	beforeSave func(context.Context, *db.Record) error
}

// DefineProviderModel validates the app's provider field and column ownership.
func DefineProviderModel(options ProviderModelOptions) (*ProviderModel, error) {
	if options.Table == defaultPersistenceTables.Providers {
		return nil, errors.New("provider models require the app-owned relation that stores password credentials")
	}
	fields := []db.Field{
		db.ULID("id", "id", false),
		db.ULID("userId", "user_id", false),
		db.Text("provider", db.TextOptions{Max: 64, Required: true}),
		providerSubjectField(),
		db.EmailAddress("email", db.EmailOptions{}),
		db.Text("label", db.TextOptions{Max: 255}),
		db.Text("name", db.TextOptions{Max: 255}),
		db.Text("avatarUrl", db.TextOptions{Column: "avatar_url", Max: 2048}),
		providerTimestamp("emailVerifiedAt", "email_verified_at", db.ManualTime),
		db.JSON("profile", db.JSONOptions{Column: "profile_json"}),
		db.PasswordWithOptions("password", db.PasswordOptions{Column: "password_hash", Length: 4096}),
		providerTimestamp("createdAt", "created_at", db.CreationTime),
		providerTimestamp("updatedAt", "updated_at", db.UpdateTime),
		providerTimestamp("lastLoginAt", "last_login_at", db.ManualTime),
	}
	records, err := db.DefineModel(db.ModelOptions{Table: options.Table, Primary: "id", Fields: append(fields, options.Fields...)})
	if err != nil {
		return nil, err
	}
	return &ProviderModel{table: options.Table, records: records, beforeSave: options.BeforeSave}, nil
}

// WithProviderModel uses the model for verified external and password provider writes.
func (service *Service) WithProviderModel(model *ProviderModel) (*Service, error) {
	if model == nil || model.records == nil || model.table != service.persistence.tables.Providers || !service.ownsPasswordProvider() {
		return nil, errors.New("provider model must use the configured app-owned Auth table")
	}
	configured := *service
	configured.providerRecords = model
	return &configured, nil
}

// ProviderRecord reads an application provider record scoped to an already authorized account.
func (service *Service) ProviderRecord(ctx context.Context, user User, id string) (*db.Record, error) {
	if service.providerRecords == nil {
		return nil, errors.New("no application provider model is configured")
	}
	if !db.ValidID(user.ID) || !db.ValidID(id) {
		return nil, sql.ErrNoRows
	}
	return service.providerRecords.query(service.pool, user.ID, id).First(ctx)
}

// query binds the record lookup to its account and the caller's connection.
func (model *ProviderModel) query(conn db.Connection, owner, id string) db.Query {
	return model.records.Query(conn).Where("id", id).Where("userId", owner)
}

// providerTimestamp retains the Auth relation's MariaDB UTC calendar representation.
func providerTimestamp(name, column string, generation db.TimestampGeneration) db.Field {
	return db.TimestampWithOptions(name, db.TimestampOptions{
		Column: column, Datetime: true, Precision: 3, Generation: generation,
	})
}

// providerSubjectField reuses text validation with byte-exact issuer subject storage.
func providerSubjectField() db.Field {
	field := db.Text("providerUserId", db.TextOptions{Column: "subject", Required: true, Max: 255})
	bind := field.Bind
	field.Bind = func() db.BoundField { return &providerSubjectValue{BoundField: bind()} }
	field.Storage = migrations.SchemaColumn{SQLType: "varbinary(255)"}
	return field
}

// providerSubjectValue binds an issuer's validated subject without collation conversion.
type providerSubjectValue struct{ db.BoundField }

// Prepare writes the exact UTF-8 bytes accepted by provider verification.
func (value *providerSubjectValue) Prepare(ctx context.Context) (driver.Value, error) {
	text, err := value.BoundField.Prepare(ctx)
	if err != nil {
		return nil, err
	}
	return []byte(text.(string)), nil
}

// save verifies the service-owned binding and retains or replaces only the authorized credential.
func (model *ProviderModel) save(ctx context.Context, record *db.Record, id, owner, name, subject, hash string) error {
	if model.beforeSave != nil {
		if err := model.beforeSave(ctx, record); err != nil {
			return err
		}
	}
	for field, expected := range map[string]string{
		"id": id, "userId": owner, "provider": name, "providerUserId": subject,
	} {
		if value, _ := record.Value(field); value != expected {
			return errors.New("provider behavior changed the Auth binding")
		}
	}
	var credential any
	if hash != "" {
		credential = passwordhash.Prepared(hash)
	}
	if err := record.Set("password", credential); err != nil {
		return err
	}
	return record.Save(ctx)
}

// setModeledProviderIdentity assigns the authenticated link's stable provider identifiers.
func setModeledProviderIdentity(record *db.Record, id, owner, name, subject string) error {
	if !record.Persisted() {
		if err := record.Set("id", id); err != nil {
			return err
		}
	}
	for field, value := range map[string]string{"userId": owner, "provider": name, "providerUserId": subject} {
		if err := record.Set(field, value); err != nil {
			return err
		}
	}
	return nil
}

// writeModeledPassword applies app-owned fields during the caller's locked credential write.
func (service *Service) writeModeledPassword(ctx context.Context, tx *sql.Tx, user User, id, hash string) (string, error) {
	model := service.providerRecords
	var record *db.Record
	var err error
	if id == "" {
		id, err = db.NewID()
		if err != nil {
			return "", err
		}
		record, err = model.records.New(tx)
	} else {
		record, err = model.query(tx, user.ID, id).First(ctx)
	}
	if err != nil {
		return "", err
	}
	if err := setModeledProviderIdentity(record, id, user.ID, "password", user.Email); err != nil {
		return "", err
	}
	if err := record.Set("email", user.Email); err != nil {
		return "", err
	}
	if err := record.Set("label", passwordLabel); err != nil {
		return "", err
	}
	return id, model.save(ctx, record, id, user.ID, "password", user.Email, hash)
}

// touchModeledPassword records verified use while the caller still holds the credential lock.
func (service *Service) touchModeledPassword(ctx context.Context, tx *sql.Tx, user User) error {
	model := service.providerRecords
	record, err := model.records.Query(tx).Where("userId", user.ID).Where("provider", "password").First(ctx)
	if err != nil {
		return err
	}
	if err := record.Set("lastLoginAt", time.Now().UTC()); err != nil {
		return err
	}
	id, _ := record.Value("id")
	recordID, ok := id.(string)
	if !ok {
		return errors.New("missing persisted password provider identifier")
	}
	return model.save(ctx, record, recordID, user.ID, "password", user.Email, "")
}

// saveModeledProvider inserts a complete record and resolves any concurrent claim of its subject.
func (service *Service) saveModeledProvider(ctx context.Context, tx *sql.Tx, owner, name string, profile verifiedProviderProfile, used bool) (ProviderSummary, error) {
	id, linkedOwner, err := service.modeledProviderLink(ctx, tx, name, profile.Subject, false)
	if err == nil {
		return service.refreshModeledProvider(ctx, tx, id, linkedOwner, owner, name, profile, used)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return ProviderSummary{}, err
	}
	id, err = db.NewID()
	if err != nil {
		return ProviderSummary{}, err
	}
	record, err := service.providerRecords.records.New(tx)
	if err != nil {
		return ProviderSummary{}, err
	}
	if err := setModeledProviderIdentity(record, id, owner, name, profile.Subject); err != nil {
		return ProviderSummary{}, err
	}
	saved, err := service.writeModeledProfile(ctx, record, id, owner, name, profile, used)
	var duplicate *mysql.MySQLError
	if !errors.As(err, &duplicate) || duplicate.Number != 1062 {
		return saved, err
	}
	// The locking read sees the committed winner even if the first read used a snapshot.
	id, linkedOwner, lookupErr := service.modeledProviderLink(ctx, tx, name, profile.Subject, true)
	if errors.Is(lookupErr, sql.ErrNoRows) {
		return ProviderSummary{}, ErrProviderLinked
	}
	if lookupErr != nil {
		return ProviderSummary{}, lookupErr
	}
	return service.refreshModeledProvider(ctx, tx, id, linkedOwner, owner, name, profile, used)
}

// modeledProviderLink reads a byte-exact subject and takes a row lock after a competing insert.
func (service *Service) modeledProviderLink(ctx context.Context, tx *sql.Tx, name, subject string, lock bool) (id, owner string, err error) {
	query := "SELECT id,user_id FROM " + authRelation(service.persistence.tables.Providers) + " WHERE provider=? AND subject=?"
	if lock {
		query += " FOR UPDATE"
	}
	err = tx.QueryRowContext(ctx, query, name, []byte(subject)).Scan(&id, &owner)
	return
}

// refreshModeledProvider updates only an owned link on the transaction that locked its account.
func (service *Service) refreshModeledProvider(ctx context.Context, tx *sql.Tx, id, linkedOwner, owner, name string, profile verifiedProviderProfile, used bool) (ProviderSummary, error) {
	if linkedOwner != owner {
		return ProviderSummary{}, &ProviderLinkedError{Provider: name, ProviderUserID: profile.Subject, UserID: linkedOwner}
	}
	record, err := service.providerRecords.query(tx, owner, id).First(ctx)
	if err != nil {
		return ProviderSummary{}, err
	}
	return service.writeModeledProfile(ctx, record, id, owner, name, profile, used)
}

// writeModeledProfile lets the application derive required metadata before the verified link is saved.
func (service *Service) writeModeledProfile(ctx context.Context, record *db.Record, id, owner, name string, profile verifiedProviderProfile, used bool) (ProviderSummary, error) {
	for field, text := range map[string]string{
		"email": profile.Email, "name": profile.Name, "label": profile.Label, "avatarUrl": profile.AvatarURL,
	} {
		var value any
		if text != "" {
			value = text
		}
		if err := record.Set(field, value); err != nil {
			return ProviderSummary{}, err
		}
	}
	if err := record.Set("emailVerifiedAt", verifiedTime(profile.EmailVerifiedAt)); err != nil {
		return ProviderSummary{}, err
	}
	var metadata any
	if profile.metadata != nil {
		metadata = json.RawMessage(*profile.metadata)
	}
	if err := record.Set("profile", metadata); err != nil {
		return ProviderSummary{}, err
	}
	if used {
		if err := record.Set("lastLoginAt", time.Now().UTC()); err != nil {
			return ProviderSummary{}, err
		}
	}
	if err := service.providerRecords.save(ctx, record, id, owner, name, profile.Subject, ""); err != nil {
		return ProviderSummary{}, err
	}
	return ProviderSummary{ID: id, Provider: name, Label: modeledProviderText(record, "label"),
		Email: modeledProviderText(record, "email"), AvatarURL: modeledProviderText(record, "avatarUrl")}, nil
}

// modeledProviderText projects app-normalized display metadata into the public summary.
func modeledProviderText(record *db.Record, field string) *string {
	value, _ := record.Value(field)
	text, _ := value.(string)
	return optionalText(text)
}
