package auth

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

// SessionModelOptions extends Auth sessions with application-owned fields and write behavior.
type SessionModelOptions struct {
	// Table selects the same relation used by the app's Auth migrations.
	Table string
	// Fields adds fields whose columns are owned by the application.
	Fields []db.Field
	// BeforeSave initializes or validates app fields on issuance and authenticated usage.
	BeforeSave func(context.Context, *db.Record) error
}

// SessionModel composes the native session fields with the application's own fields.
type SessionModel struct {
	table      string
	records    *db.Model
	beforeSave func(context.Context, *db.Record) error
}

// DefineSessionModel validates column ownership while preserving the Auth session schema.
func DefineSessionModel(options SessionModelOptions) (*SessionModel, error) {
	table := options.Table
	if table == "" {
		table = defaultPersistenceTables.Sessions
	}
	fields := []db.Field{
		db.ULID("id", "session_id", false),
		db.ULID("userId", "user_id", false),
		(db.Field{
			Name: "tokenHash", Column: "token_digest",
			Bind:    func() db.BoundField { return &authDigestField{} },
			Storage: migrations.SchemaColumn{SQLType: "binary(32)"},
		}).Hidden(),
		db.Text("name", db.TextOptions{Max: 120}),
		db.Text("ipAddress", db.TextOptions{Column: "ip_address", Max: 45}),
		db.Text("userAgent", db.TextOptions{Column: "user_agent"}).Hidden(),
		db.Text("browser", db.TextOptions{Max: 64}),
		db.Text("operatingSystem", db.TextOptions{Column: "operating_system", Max: 64}),
		db.Text("device", db.TextOptions{Max: 120}),
		db.Text("location", db.TextOptions{Max: 160}),
		authTimestamp("expiresAt", "expires_at", true, true),
		authTimestamp("createdAt", "issued_at", false, false),
		authTimestamp("lastUsedAt", "last_used_at", false, false),
		authTimestamp("revokedAt", "revoked_at", false, false),
	}
	records, err := db.DefineModel(db.ModelOptions{Table: table, Primary: "id", Fields: append(fields, options.Fields...)})
	if err != nil {
		return nil, err
	}
	return &SessionModel{table: table, records: records, beforeSave: options.BeforeSave}, nil
}

// WithSessionModel returns a copy of Auth using the chosen field model for session writes.
func (service *Service) WithSessionModel(model *SessionModel) (*Service, error) {
	if model == nil || model.records == nil || model.table != service.persistence.tables.Sessions {
		return nil, errors.New("session model must use the configured Auth table")
	}
	configured := *service
	configured.sessions = model
	return &configured, nil
}

// SessionRecord loads the configured model for a session within an already authorized account.
func (service *Service) SessionRecord(ctx context.Context, user User, id string) (*db.Record, error) {
	if service.sessions == nil {
		return nil, errors.New("no application session model is configured")
	}
	if !db.ValidID(user.ID) || !db.ValidID(id) {
		return nil, sql.ErrNoRows
	}
	return service.sessions.records.Query(service.pool).Where("id", id).Where("userId", user.ID).First(ctx)
}

// save runs app behavior inside the authentication transaction and verifies its credential binding.
func (model *SessionModel) save(ctx context.Context, record *db.Record, id, userID string, digest []byte) error {
	if model.beforeSave != nil {
		if err := model.beforeSave(ctx, record); err != nil {
			return err
		}
	}
	recordID, _ := record.Value("id")
	recordUser, _ := record.Value("userId")
	actual, _ := record.Value("tokenHash")
	recordDigest, _ := actual.([]byte)
	if recordID != id || recordUser != userID || !bytes.Equal(recordDigest, digest) {
		return errors.New("session behavior changed the Auth binding")
	}
	return record.Save(ctx)
}

// insertModeledSession applies app fields before the session is inserted on the caller's transaction.
func (service *Service) insertModeledSession(ctx context.Context, tx *sql.Tx, id, userID string, digest []byte, deadline string, options SessionOptions) error {
	var issued string
	if err := tx.QueryRowContext(ctx, "SELECT CAST(UTC_TIMESTAMP(6) AS CHAR)").Scan(&issued); err != nil {
		return err
	}
	record, err := service.sessions.records.New(tx)
	if err != nil {
		return err
	}
	for name, value := range map[string]any{
		"id": id, "userId": userID, "tokenHash": digest, "expiresAt": deadline, "createdAt": issued,
		"name": options.Name, "ipAddress": options.IPAddress, "userAgent": options.UserAgent,
		"browser": options.Browser, "operatingSystem": options.OperatingSystem,
		"device": options.Device, "location": options.Location,
	} {
		if text, ok := value.(string); ok && text == "" {
			continue
		}
		if err := record.Set(name, value); err != nil {
			return err
		}
	}
	return service.sessions.save(ctx, record, id, userID, digest)
}

// touchModeledSession rechecks the live bearer under its row lock before running the usage hook.
func (service *Service) touchModeledSession(ctx context.Context, user User, digest []byte, maxAge time.Duration) (string, error) {
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var id sql.NullString
	var recent bool
	var used string
	err = tx.QueryRowContext(ctx, `SELECT session_id,CAST(UTC_TIMESTAMP(6) AS CHAR),
		(?=0 OR COALESCE(issued_at BETWEEN TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)) AND UTC_TIMESTAMP(6), FALSE))
		FROM `+authRelation(service.persistence.tables.Sessions)+`
		WHERE token_digest=? AND user_id=? AND `+activeSession+` FOR UPDATE`,
		maxAge, -maxAge.Microseconds(), digest, user.ID).Scan(&id, &used, &recent)
	if err != nil {
		return "", err
	}
	if !recent {
		return "", ErrSessionStale
	}
	sessionID, err := service.ensureSessionID(ctx, tx, digest, id)
	if err != nil {
		return "", err
	}
	record, err := service.sessions.records.Query(tx).Where("id", sessionID).Where("userId", user.ID).First(ctx)
	if err != nil {
		return "", err
	}
	if err := record.Set("lastUsedAt", used); err != nil {
		return "", err
	}
	if ip := sessionOptions(ctx).IPAddress; ip != "" {
		if err := record.Set("ipAddress", ip); err != nil {
			return "", err
		}
	}
	if err := service.sessions.save(ctx, record, sessionID, user.ID, digest); err != nil {
		return "", err
	}
	return sessionID, tx.Commit()
}

// authDigestField binds a private SHA-256 credential digest to a binary column.
type authDigestField struct{ value []byte }

// Set accepts the framework's SHA-256 digest and isolates it from the caller's buffer.
func (field *authDigestField) Set(value any) error {
	digest, ok := value.([]byte)
	if !ok || len(digest) != 32 {
		return errors.New("invalid credential digest")
	}
	field.value = bytes.Clone(digest)
	return nil
}

// Scan loads the binary digest returned by MariaDB.
func (field *authDigestField) Scan(value any) error { return field.Set(value) }

// Prepare returns the driver value for the digest.
func (field *authDigestField) Prepare(context.Context) (driver.Value, error) {
	return field.value, nil
}

// Saved acknowledges a successful write. Digest state requires no additional bookkeeping.
func (field *authDigestField) Saved() {}

// Display provides trusted record access. The model hides the digest from JSON.
func (field *authDigestField) Display() (any, bool) { return bytes.Clone(field.value), true }

// authTimestamp preserves the microsecond UTC representation of Auth dates.
func authTimestamp(name, column string, required, openEnded bool) db.Field {
	return db.Field{
		Name: name, Column: column,
		Bind:    func() db.BoundField { return &authTimeField{required: required, openEnded: openEnded} },
		Storage: migrations.SchemaColumn{SQLType: "datetime(6)", Nullable: !required},
	}
}

// authTimeField retains the original precision of Auth-owned DATETIME columns.
type authTimeField struct {
	value     time.Time
	required  bool
	openEnded bool
}

// Set accepts SQL calendar time or a trusted Go instant and retains SQL NULL for optional values.
func (field *authTimeField) Set(value any) error {
	switch value := value.(type) {
	case nil:
		field.value = time.Time{}
	case time.Time:
		field.value = value.UTC().Truncate(time.Microsecond)
	case string:
		parsed, err := time.Parse(time.DateTime, value)
		if err != nil {
			return err
		}
		field.value = parsed
	case []byte:
		return field.Set(string(value))
	default:
		return errors.New("invalid authentication timestamp")
	}
	return nil
}

// Scan reads MariaDB calendar components as UTC even when the driver has a local timezone.
func (field *authTimeField) Scan(value any) error {
	if instant, ok := value.(time.Time); ok {
		return field.Set(instant.Format(time.DateTime + ".000000"))
	}
	return field.Set(value)
}

// Prepare binds microseconds without the driver interpreting the time in its local timezone.
func (field *authTimeField) Prepare(context.Context) (driver.Value, error) {
	if field.value.IsZero() {
		if field.required {
			return nil, errors.New("authentication timestamp is required")
		}
		return nil, nil
	}
	return field.value.Format(time.DateTime + ".000000"), nil
}

// Saved acknowledges the write. The bound timestamp already matches the stored value.
func (field *authTimeField) Saved() {}

// Display returns the app's trusted UTC timestamp, with nil for an absent value.
func (field *authTimeField) Display() (any, bool) {
	if field.value.IsZero() || field.openEnded && field.value.Format(time.DateTime+".000000") == nonExpiringSessionDeadline {
		return nil, true
	}
	return field.value, true
}
