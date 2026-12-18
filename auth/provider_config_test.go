package auth

import (
	"database/sql"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

// TestConfiguredProviderRegistry verifies startup policy against existing accounts and signed issuer proof.
func TestConfiguredProviderRegistry(t *testing.T) {
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("requires a disposable MariaDB database")
	}
	config, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(config.DBName, "db3_go_test_") {
		t.Fatal("a disposable db3_go_test_ database is required")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	service, err := New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	accountID, err := db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	email := strings.ToLower(accountID) + "@gmail.com"
	const password = "synthetic password for provider policy"
	registered, err := service.Register(ctx, "Provider policy owner", email, password)
	if err != nil {
		t.Fatal(err)
	}
	private, key, claims := googleFixture(t, "configured-registry")
	claims["sub"], claims["email"] = accountID, email
	proof := googleProof(t, private, key.KeyID, claims, nil)
	google := GoogleOptions{ClientIDs: []string{" notes-fixture-client "}, StaticKeys: []GoogleJWK{key}}
	const workspace = "workspace"
	configured, err := service.WithProviderRegistry(ProviderRegistry{
		"password":     {Disabled: true},
		GoogleProvider: {Disabled: true, Google: &GoogleOptions{}},
		workspace:      {Google: &google},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(configured.ConfiguredProviders(), []string{workspace}) ||
		!slices.Equal(service.ConfiguredProviders(), []string{"password"}) {
		t.Fatal("replacing the registry must leave the original service and disabled entries isolated")
	}
	if _, err := configured.Login(ctx, email, password); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatalf("disabled password policy must refuse existing credentials: %v", err)
	}
	if _, err := configured.Register(ctx, "Unadmitted owner", "unadmitted@example.test", password); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatalf("disabled password policy must refuse registration: %v", err)
	}
	if user, err := configured.Authenticate(ctx, registered.Token); err != nil || user.ID != registered.User.ID {
		t.Fatalf("saved owner session must survive registry replacement: %v", err)
	}
	if _, err := configured.IssueTokenForProvider(ctx, GoogleProvider, proof); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatalf("the disabled canonical namespace must refuse proof: %v", err)
	}
	link, err := configured.LinkProvider(ctx, registered.User, workspace, proof)
	if err != nil || link.Provider != workspace {
		t.Fatalf("a configured alias must use its own saved namespace: %v", err)
	}
	resumed, err := configured.IssueTokenForProvider(ctx, workspace, proof)
	if err != nil || resumed.User.ID != registered.User.ID {
		t.Fatalf("the alias must reopen the linked account: %v", err)
	}
	if _, err := service.WithProviderRegistry(ProviderRegistry{"invalid": {}}); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatalf("an unknown enabled driver must refuse configuration: %v", err)
	}
	restored, err := configured.WithProviderRegistry(ProviderRegistry{"password": {}})
	if err != nil {
		t.Fatal(err)
	}
	if session, err := restored.Login(ctx, email, password); err != nil || session.User.ID != registered.User.ID {
		t.Fatalf("re-enabling password sign-in must restore access: %v", err)
	}
	if links, err := restored.ProvidersFor(ctx, registered.User); err != nil || len(links) != 2 || links[1].ID != link.ID {
		t.Fatalf("replacing the registry must preserve provider link rows: %v", err)
	}
}
