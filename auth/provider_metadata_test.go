package auth

import (
	"database/sql"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

// TestProviderMetadataHydratesIdentity verifies typed account fields on the normal service entry points.
func TestProviderMetadataHydratesIdentity(t *testing.T) {
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("requires a disposable MariaDB database")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(config.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	config.ParseTime = false
	config.Loc = time.FixedZone("fixture", 5*60*60)
	connector, err := mysql.NewConnector(config)
	if err != nil {
		t.Fatal(err)
	}
	pool := sql.OpenDB(connector)
	t.Cleanup(func() { _ = pool.Close() })
	service, err := New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	private, key, claims := googleFixture(t, "provider-metadata")
	provider, err := NewGoogleAuthProvider(GoogleOptions{
		ClientIDs: []string{"notes-fixture-client"}, StaticKeys: []GoogleJWK{key},
	})
	if err != nil {
		t.Fatal(err)
	}
	service, err = service.WithProvider(provider)
	if err != nil {
		t.Fatal(err)
	}
	id, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	avatar := "https://example.test/metadata-avatar.png"
	email := strings.ToLower(id) + "@gmail.com"
	claims["sub"], claims["email"], claims["picture"] = id, email, avatar
	issuedAt := time.Unix(claims["iat"].(int64), 0).UTC()
	proof := googleProof(t, private, key.KeyID, claims, nil)
	created, err := service.IssueTokenForProvider(t.Context(), GoogleProvider, proof)
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataIdentity(t, created.User, created.User.ID, email, avatar, issuedAt)
	current, err := service.AuthenticateRecent(t.Context(), created.Token, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataIdentity(t, current, created.User.ID, email, avatar, issuedAt)
	devices, err := service.TokensFor(t.Context(), current)
	if err != nil || len(devices) != 1 || devices[0].ID != created.ID || devices[0].CreatedAt == nil ||
		devices[0].ExpiresAt == nil || devices[0].LastUsedAt == nil {
		t.Fatalf("session dates must work with the same SQL time options: %v", err)
	}
	byAddress, found, err := service.FindByEmail(t.Context(), email)
	if err != nil || !found {
		t.Fatalf("account lookup failed: %v", err)
	}
	assertMetadataIdentity(t, byAddress, created.User.ID, email, avatar, issuedAt)

	claims["email"], claims["email_verified"], claims["picture"] = "updated@example.test", false, "https://example.test/reported.png"
	returning, err := service.IssueTokenForProvider(t.Context(), GoogleProvider, googleProof(t, private, key.KeyID, claims, nil))
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataIdentity(t, returning.User, created.User.ID, email, avatar, issuedAt)

	const password = "Fixture provider account password 8!"
	if _, err := service.AddPasswordProvider(t.Context(), current, password); err != nil {
		t.Fatal(err)
	}
	loggedIn, err := service.Login(t.Context(), email, password)
	if err != nil {
		t.Fatal(err)
	}
	assertMetadataIdentity(t, loggedIn.User, created.User.ID, email, avatar, issuedAt)
	byID, found, err := service.FindUser(t.Context(), current.ID)
	if err != nil || !found {
		t.Fatalf("account lookup failed: %v", err)
	}
	assertMetadataIdentity(t, byID, created.User.ID, email, avatar, issuedAt)
	encoded, err := json.Marshal(byID)
	if err != nil {
		t.Fatal(err)
	}
	var public map[string]any
	if json.Unmarshal(encoded, &public) != nil || len(public) != 3 || public["id"] != byID.ID {
		t.Fatal("the account JSON projection exposed private metadata")
	}
}

// assertMetadataIdentity checks identity and coordinates all timestamp comparisons in UTC.
func assertMetadataIdentity(t *testing.T, account User, id, email, avatar string, verified time.Time) {
	t.Helper()
	if account.ID != id || account.Email != email || account.AvatarURL != avatar ||
		!account.EmailVerifiedAt.Equal(verified) || account.EmailVerifiedAt.Location() != time.UTC {
		t.Fatal("the account identity did not preserve its verified email and avatar")
	}
}
