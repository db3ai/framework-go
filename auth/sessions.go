package auth

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
)

// DeviceDescription holds the display metadata recognized in a user-agent string.
type DeviceDescription struct {
	Browser         string
	OperatingSystem string
	Device          string
}

// DescribeUserAgent applies the framework's ordered browser, system and device rules.
func DescribeUserAgent(agent string) DeviceDescription {
	var description DeviceDescription
	for _, rule := range []struct {
		name string
		tags []string
	}{
		{"Edge", []string{"Edg/", "Edge/", "EdgA/", "EdgiOS/"}},
		{"Opera", []string{"OPR/", "Opera"}},
		{"Firefox", []string{"Firefox/", "FxiOS/"}},
		{"Chrome", []string{"CriOS/", "Chrome/"}},
		{"Safari", []string{"Safari/"}},
	} {
		if containsTag(agent, rule.tags...) {
			description.Browser = rule.name
			break
		}
	}
	switch {
	case containsTag(agent, "iPhone", "iPad", "iPod"):
		description.OperatingSystem = "iOS"
	case strings.Contains(agent, "Android"):
		description.OperatingSystem = "Android"
	case containsTag(agent, "Mac OS X", "Macintosh"):
		description.OperatingSystem = "macOS"
	case strings.Contains(agent, "Windows"):
		description.OperatingSystem = "Windows"
	case strings.Contains(agent, "CrOS"):
		description.OperatingSystem = "ChromeOS"
	case strings.Contains(agent, "Linux"):
		description.OperatingSystem = "Linux"
	}
	switch {
	case strings.Contains(agent, "iPhone"):
		description.Device = "iPhone"
	case strings.Contains(agent, "iPad"):
		description.Device = "iPad"
	case strings.Contains(agent, "Android") && strings.Contains(agent, "Mobile"):
		description.Device = "Phone"
	case strings.Contains(agent, "Android"):
		description.Device = "Tablet"
	case description.OperatingSystem != "":
		description.Device = "Computer"
	}
	return description
}

// containsTag finds one recognized literal in a user agent.
func containsTag(agent string, tags ...string) bool {
	for _, tag := range tags {
		if strings.Contains(agent, tag) {
			return true
		}
	}
	return false
}

// SessionLabel prefers the caller's session name and recognized operating system.
func SessionLabel(name string, description DeviceDescription) string {
	if name == "" {
		name = description.Browser
	}
	place := description.OperatingSystem
	if place == "" {
		place = description.Device
	}
	switch {
	case name != "" && place != "":
		return name + " (" + place + ")"
	case name != "":
		return name
	case place != "":
		return place
	default:
		return "Unknown device"
	}
}

// RequestLocation reads the display location from headers supplied by a trusted ingress.
func RequestLocation(headers http.Header) string {
	var parts []string
	for _, name := range []string{"CF-IPCity", "CF-Region", "CF-IPCountry"} {
		values := headers.Values(name)
		if len(values) != 1 || values[0] == "" || values[0] == "XX" || values[0] == "T1" {
			continue
		}
		value := values[0]
		if decoded, err := url.PathUnescape(value); err == nil && utf8.ValidString(decoded) {
			value = decoded
		}
		parts = append(parts, value)
	}
	return strings.Join(parts, ", ")
}

// SessionOptions carries request metadata supplied by the application, with optional device overrides.
type SessionOptions struct {
	Name      string
	IPAddress string
	UserAgent string
	Location  string
	DeviceDescription
	// ExpiresAt overrides the relative expiry. A pointer to the zero time disables expiry.
	ExpiresAt *time.Time
	// ExpiresIn overrides the service's default session lifetime when ExpiresAt is absent.
	ExpiresIn *time.Duration
}

type sessionOptionsKey struct{}

// WithSessionOptions attaches metadata to session issuance and the peer address to authentication.
func WithSessionOptions(ctx context.Context, options SessionOptions) context.Context {
	return context.WithValue(ctx, sessionOptionsKey{}, options)
}

// sessionOptions reads the request-local metadata without mutating a shared auth service.
func sessionOptions(ctx context.Context) SessionOptions {
	options, _ := ctx.Value(sessionOptionsKey{}).(SessionOptions)
	return options
}

// AuthenticatedSession binds the verified account to its public session identifier.
type AuthenticatedSession struct {
	User User
	ID   string
}

// SessionData is the account settings projection, with no credential or raw user agent.
type SessionData struct {
	ID              string  `json:"id"`
	Name            *string `json:"name"`
	IPAddress       *string `json:"ipAddress"`
	Browser         *string `json:"browser"`
	OperatingSystem *string `json:"operatingSystem"`
	Device          *string `json:"device"`
	Label           string  `json:"label"`
	Location        *string `json:"location"`
	ExpiresAt       *string `json:"expiresAt"`
	LastUsedAt      *string `json:"lastUsedAt"`
	CreatedAt       *string `json:"createdAt"`
}

const activeSession = `revoked_at IS NULL AND expires_at > UTC_TIMESTAMP(6)`

// The far-future deadline marks a session without a deadline while legacy readers
// continue to admit it and continue to honor its expiry when it is revoked.
const nonExpiringSessionDeadline = "9999-12-31 23:59:59.999999"

// setRevokedSession also moves the effective expiry so pre-upgrade readers reject the credential.
const setRevokedSession = `SET revoked_at=UTC_TIMESTAMP(6), expires_at=LEAST(expires_at, UTC_TIMESTAMP(6))`

// CreateToken issues a bearer for a saved identity whose authentication the host has already verified.
// The caller owns the decision to issue it, including any required second-factor proof.
func (service *Service) CreateToken(ctx context.Context, user User) (Session, error) {
	if !db.ValidID(user.ID) {
		return Session{}, ErrSession
	}
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback()
	canonical, err := scanUser(tx.QueryRowContext(ctx, "SELECT "+userColumns+" FROM "+service.identityRelation()+" WHERE id=? FOR UPDATE", user.ID))
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, ErrSession
	}
	if err != nil {
		return Session{}, err
	}
	return service.commitSession(ctx, tx, canonical)
}

// sessionDeadline resolves trusted issuance settings to the stored deadline and public expiry.
func (service *Service) sessionDeadline(options SessionOptions) (time.Time, string, error) {
	lifetime := service.lifetime
	if options.ExpiresIn != nil {
		lifetime = *options.ExpiresIn
	}
	deadline := time.Now().Add(lifetime)
	if options.ExpiresAt != nil {
		deadline = *options.ExpiresAt
	}
	if deadline.IsZero() {
		return time.Time{}, nonExpiringSessionDeadline, nil
	}
	deadline = deadline.UTC().Truncate(time.Microsecond)
	stored := deadline.Format("2006-01-02 15:04:05.000000")
	if deadline.Year() < 1000 || deadline.Year() > 9999 || stored == nonExpiringSessionDeadline {
		return time.Time{}, "", errors.New("invalid session expiry")
	}
	return deadline, stored, nil
}

// insertSession records the session and checks for a previous device under the caller's account lock.
func (service *Service) insertSession(ctx context.Context, tx *sql.Tx, user User) (Session, error) {
	options := sessionOptions(ctx)
	described := DescribeUserAgent(options.UserAgent)
	if options.Browser == "" {
		options.Browser = described.Browser
	}
	if options.OperatingSystem == "" {
		options.OperatingSystem = described.OperatingSystem
	}
	if options.Device == "" {
		options.Device = described.Device
	}
	for _, field := range []struct {
		value string
		limit int
	}{{options.Name, 120}, {options.IPAddress, 45}, {options.Browser, 64},
		{options.OperatingSystem, 64}, {options.Device, 120}, {options.Location, 160}} {
		if field.value != "" && (!utf8.ValidString(field.value) || len(utf16.Encode([]rune(field.value))) > field.limit) {
			return Session{}, errors.New("invalid session metadata")
		}
	}
	expires, deadline, err := service.sessionDeadline(options)
	if err != nil {
		return Session{}, err
	}
	var knownAccount, knownDevice bool
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) > 0, COALESCE(MAX(BINARY browser <=> BINARY ? AND BINARY operating_system <=> BINARY ? AND BINARY device <=> BINARY ?),0)
		FROM `+authRelation(service.persistence.tables.Sessions)+` WHERE user_id=?`, optionalText(options.Browser), optionalText(options.OperatingSystem), optionalText(options.Device), user.ID).
		Scan(&knownAccount, &knownDevice); err != nil {
		return Session{}, err
	}
	id, err := db.NewID()
	if err != nil {
		return Session{}, err
	}
	token, digest, err := newCredential()
	if err != nil {
		return Session{}, err
	}
	if service.sessions != nil {
		err = service.insertModeledSession(ctx, tx, id, user.ID, digest[:], deadline, options)
	} else {
		_, err = tx.ExecContext(ctx, `INSERT INTO `+authRelation(service.persistence.tables.Sessions)+`
			(token_digest,user_id,expires_at,issued_at,session_id,name,ip_address,user_agent,browser,operating_system,device,location)
			VALUES (?,?,?,UTC_TIMESTAMP(6),?,?,?,?,?,?,?,?)`, digest[:], user.ID, deadline, id, optionalText(options.Name), optionalText(options.IPAddress),
			optionalText(options.UserAgent), optionalText(options.Browser), optionalText(options.OperatingSystem), optionalText(options.Device), optionalText(options.Location))
	}
	if err != nil {
		return Session{}, err
	}
	return Session{User: user, Token: token, ExpiresAt: expires, ID: id, NewDevice: knownAccount && !knownDevice}, nil
}

// ensureSessionID assigns a stable independent identifier to a row written by an older Go host.
func (service *Service) ensureSessionID(ctx context.Context, conn db.Connection, digest []byte, id sql.NullString) (string, error) {
	if id.Valid {
		return id.String, nil
	}
	value, err := db.NewID()
	if err != nil {
		return "", err
	}
	updated, err := conn.ExecContext(ctx, `UPDATE `+authRelation(service.persistence.tables.Sessions)+` SET session_id=? WHERE token_digest=? AND session_id IS NULL`, value, digest)
	if err != nil {
		return "", err
	}
	if affected, err := updated.RowsAffected(); err != nil || affected > 0 {
		return value, err
	}
	if err = conn.QueryRowContext(ctx, `SELECT session_id FROM `+authRelation(service.persistence.tables.Sessions)+` WHERE token_digest=?`, digest).Scan(&value); err != nil {
		return "", err
	}
	return value, nil
}

// TokensFor returns the account's active sessions with stable IDs and display metadata.
func (service *Service) TokensFor(ctx context.Context, user User) ([]SessionData, error) {
	rows, err := service.pool.QueryContext(ctx, `SELECT session_id,IF(session_id IS NULL,token_digest,NULL),name,ip_address,browser,operating_system,device,location,
		TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',NULLIF(expires_at,?)),
		TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',last_used_at),
		TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',issued_at)
		FROM `+authRelation(service.persistence.tables.Sessions)+` WHERE user_id=? AND `+activeSession+` ORDER BY issued_at DESC, session_id DESC`, nonExpiringSessionDeadline, user.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type legacySession struct {
		index  int
		digest []byte
	}
	var legacy []legacySession
	result := []SessionData{}
	for rows.Next() {
		var session SessionData
		var id sql.NullString
		var digest []byte
		var expiry, lastUsed, created sql.NullInt64
		if err := rows.Scan(&id, &digest, &session.Name, &session.IPAddress, &session.Browser, &session.OperatingSystem,
			&session.Device, &session.Location, &expiry, &lastUsed, &created); err != nil {
			return nil, err
		}
		session.ID = id.String
		session.Label = SessionLabel(textOrEmpty(session.Name), DeviceDescription{textOrEmpty(session.Browser), textOrEmpty(session.OperatingSystem), textOrEmpty(session.Device)})
		session.ExpiresAt, session.LastUsedAt, session.CreatedAt = sessionTime(expiry), sessionTime(lastUsed), sessionTime(created)
		if !id.Valid {
			legacy = append(legacy, legacySession{index: len(result), digest: digest})
		}
		result = append(result, session)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, old := range legacy {
		id, err := service.ensureSessionID(ctx, service.pool, old.digest, sql.NullString{})
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		result[old.index].ID = id
	}
	return withoutMissingSessions(result), nil
}

// withoutMissingSessions drops a legacy row deleted concurrently by an older role.
func withoutMissingSessions(sessions []SessionData) []SessionData {
	active := sessions[:0]
	for _, session := range sessions {
		if session.ID != "" {
			active = append(active, session)
		}
	}
	return active
}

// textOrEmpty reads an optional metadata field for the device label.
func textOrEmpty(text *string) string {
	if text == nil {
		return ""
	}
	return *text
}

// sessionTime returns the shared UTC timestamp with millisecond precision.
func sessionTime(value sql.NullInt64) *string {
	if !value.Valid {
		return nil
	}
	text := time.UnixMicro(value.Int64).UTC().Format("2006-01-02T15:04:05.000Z")
	return &text
}

// RevokeToken ends one active session owned by the supplied authorized account.
func (service *Service) RevokeToken(ctx context.Context, user User, id string) (bool, error) {
	result, err := service.pool.ExecContext(ctx, `UPDATE `+authRelation(service.persistence.tables.Sessions)+` `+setRevokedSession+` WHERE user_id=? AND session_id=? AND `+activeSession, user.ID, id)
	if err != nil {
		return false, err
	}
	service.forgetRequestBearers(ctx)
	affected, err := result.RowsAffected()
	return affected > 0, err
}

// RevokeAllTokens ends every previously unrevoked session owned by this account.
func (service *Service) RevokeAllTokens(ctx context.Context, user User) (int64, error) {
	result, err := service.pool.ExecContext(ctx, service.revokeAccountSessions(), user.ID)
	if err != nil {
		return 0, err
	}
	service.forgetRequestBearers(ctx)
	return result.RowsAffected()
}

// revokeAccountSessions updates every live credential in the bound session table.
func (service *Service) revokeAccountSessions() string {
	return `UPDATE ` + authRelation(service.persistence.tables.Sessions) + ` ` + setRevokedSession + ` WHERE user_id=? AND revoked_at IS NULL`
}
