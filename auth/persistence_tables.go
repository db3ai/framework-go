package auth

import (
	"errors"
	"regexp"
	"strings"

	"github.com/db3ai/framework-go/db/migrations"
)

// PersistenceTables selects application-owned relations before Auth migrations run.
// Each empty name selects its existing framework relation.
type PersistenceTables struct {
	// Providers owns linked identities and the password provider when configured by the app.
	Providers string
	// Sessions records issued bearer tokens and device state.
	Sessions string
	// PasswordResets stores recovery proofs and their redemption state.
	PasswordResets string
	// SecondFactors stores encrypted authenticator state and recovery code digests.
	SecondFactors string
	// Passkeys stores enrolled WebAuthn credentials and revoked credential IDs.
	Passkeys string
}

var defaultPersistenceTables = PersistenceTables{
	Providers:      "db3_go_auth_providers",
	Sessions:       "db3_go_sessions",
	PasswordResets: "db3_go_password_reset_tokens",
	SecondFactors:  "db3_go_two_factor",
	Passkeys:       "db3_go_passkeys",
}

var persistenceTableName = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]{0,63}$")

// persistenceBinding keeps runtime relations and their migration plan together.
type persistenceBinding struct {
	tables PersistenceTables
	schema migrations.Set
}

// WithPersistenceTables returns Auth bound to the app's selected storage relations.
// Keep these names across restarts and register their schema with the app migrations.
func (service *Service) WithPersistenceTables(tables PersistenceTables) (*Service, error) {
	names := []struct {
		value    *string
		fallback string
	}{
		{&tables.Providers, defaultPersistenceTables.Providers},
		{&tables.Sessions, defaultPersistenceTables.Sessions},
		{&tables.PasswordResets, defaultPersistenceTables.PasswordResets},
		{&tables.SecondFactors, defaultPersistenceTables.SecondFactors},
		{&tables.Passkeys, defaultPersistenceTables.Passkeys},
	}
	seen := map[string]bool{strings.ToLower(service.IdentityTable()): true, "db3_go_password_login_attempts": true}
	for _, table := range names {
		if *table.value == "" {
			*table.value = table.fallback
		}
		name := strings.ToLower(*table.value)
		if !persistenceTableName.MatchString(*table.value) || seen[name] {
			return nil, errors.New("authentication requires distinct valid storage table names")
		}
		seen[name] = true
	}
	if service.sessions != nil && service.sessions.table != tables.Sessions {
		return nil, errors.New("session model must use the configured Auth table")
	}
	if service.providerRecords != nil && service.providerRecords.table != tables.Providers {
		return nil, errors.New("provider model must use the configured Auth table")
	}
	if service.passwordResetRecords != nil && service.passwordResetRecords.table != tables.PasswordResets {
		return nil, errors.New("password reset model must use the configured Auth table")
	}
	if service.factorRecords != nil && service.factorRecords.table != tables.SecondFactors {
		return nil, errors.New("two-factor model must use the configured Auth table")
	}
	plan, err := persistenceMigrations(service.IdentityTable(), tables)
	if err != nil {
		return nil, err
	}
	configured := *service
	configured.persistence = persistenceBinding{tables: tables, schema: plan}
	return &configured, nil
}

// authRelation quotes a table name validated at service configuration.
func authRelation(name string) string { return "`" + name + "`" }

// ownsPasswordProvider reports whether the configured provider relation owns password credentials.
func (service *Service) ownsPasswordProvider() bool {
	return service.persistence.tables.Providers != defaultPersistenceTables.Providers
}
