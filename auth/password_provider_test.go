package auth

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
)

// directoryCredential carries the same email and password fields as a Notes sign-in.
type directoryCredential struct {
	Name, Email, Password string
}

// fixtureDirectory simulates a proof-only provider for a disposable account.
type fixtureDirectory struct {
	issuer, subject string
	managed         directoryCredential
}

// Provider identifies the upstream proof issuer before the registry applies its namespace.
func (directory fixtureDirectory) Provider() string { return directory.issuer }

// Verify returns the fixture subject only after receiving the configured synthetic proof.
func (directory fixtureDirectory) Verify(_ context.Context, proof json.RawMessage) (*ProviderProfile, error) {
	var credentials directoryCredential
	if err := json.Unmarshal(proof, &credentials); err != nil || credentials.Email != directory.managed.Email || credentials.Password != directory.managed.Password {
		return nil, nil
	}
	return &ProviderProfile{Subject: directory.subject, Email: credentials.Email, Name: directory.managed.Name}, nil
}

// TestSharedPasswordProvider checks a configured verifier using the normal login and provider links.
func TestSharedPasswordProvider(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared password provider fixture")
	}
	var fixture struct {
		Version                        int
		Issuer, Subject, WrongPassword string
		UnenrolledEmail                string
		Legacy, Managed                directoryCredential
	}
	content, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-password-provider-v1.json"))
	authPersistenceCheck(t, err)
	authPersistenceCheck(t, json.Unmarshal(content, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unknown password provider fixture")
	}
	ctx := t.Context()
	pool := testdb.Open(t, "auth_driver")
	standard, err := New(pool, time.Hour)
	authPersistenceCheck(t, err)
	authPersistenceCheck(t, standard.Migrate(ctx))
	legacy, err := standard.Register(ctx, fixture.Legacy.Name, fixture.Legacy.Email, fixture.Legacy.Password)
	authPersistenceCheck(t, err)
	directory := fixtureDirectory{issuer: fixture.Issuer, subject: fixture.Subject, managed: fixture.Managed}
	delegated, err := standard.WithProviderRegistry(ProviderRegistry{"password": {Driver: directory}, "alternate": {Driver: directory}})
	authPersistenceCheck(t, err)
	if _, err := delegated.Login(ctx, fixture.Legacy.Email, fixture.Legacy.Password); !errors.Is(err, ErrCredentials) {
		t.Fatal("delegated sign-in fell back to the local password")
	}
	if user, err := delegated.Authenticate(ctx, legacy.Token); err != nil || user.ID != legacy.User.ID {
		t.Fatal("changing the provider must preserve existing bearer sessions")
	}
	if _, err := delegated.Login(ctx, fixture.Managed.Email, fixture.WrongPassword); !errors.Is(err, ErrCredentials) {
		t.Fatal("a refused directory proof authenticated")
	}
	if _, found, err := standard.FindByEmail(ctx, fixture.Managed.Email); err != nil || found {
		t.Fatal("a refused directory proof wrote an identity")
	}
	if _, err := delegated.Register(ctx, fixture.Managed.Name, fixture.UnenrolledEmail, fixture.Managed.Password); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatal("delegated sign-in enabled local registration")
	}
	if _, found, err := standard.FindByEmail(ctx, fixture.UnenrolledEmail); err != nil || found {
		t.Fatal("a refused local registration wrote an identity")
	}
	issued, err := delegated.Login(ctx, fixture.Managed.Email, fixture.Managed.Password)
	authPersistenceCheck(t, err)
	if user, err := delegated.Authenticate(ctx, issued.Token); err != nil || user.ID != issued.User.ID {
		t.Fatal("directory sign-in did not issue an ordinary bearer session")
	}
	links, err := delegated.ProvidersFor(ctx, issued.User)
	authPersistenceCheck(t, err)
	if len(links) != 1 || links[0].Provider != "password" {
		t.Fatal("the verified subject must use the configured password namespace")
	}
	owner, err := delegated.findProviderOwner(ctx, "password", fixture.Subject)
	authPersistenceCheck(t, err)
	if owner != issued.User.ID {
		t.Fatal("the saved subject must belong to the issued account")
	}
	if _, err := delegated.AddPasswordProvider(ctx, issued.User, fixture.Managed.Password); !errors.Is(err, ErrProviderUnavailable) {
		t.Fatal("delegated sign-in must keep local credential writes unavailable")
	}
	if _, err := standard.Login(ctx, fixture.Managed.Email, fixture.Managed.Password); !errors.Is(err, ErrCredentials) {
		t.Fatal("a delegated account must have no built-in password")
	}
	if session, err := standard.Login(ctx, fixture.Legacy.Email, fixture.Legacy.Password); err != nil || session.User.ID != legacy.User.ID {
		t.Fatal("the built-in provider must retain the legacy credential")
	}
	if _, err := delegated.UnlinkProvider(ctx, issued.User, "password"); !errors.Is(err, ErrLastProvider) {
		t.Fatal("removing the only linked directory credential must fail")
	}
	proof, err := json.Marshal(fixture.Managed)
	authPersistenceCheck(t, err)
	_, err = delegated.LinkProvider(ctx, issued.User, "alternate", proof)
	authPersistenceCheck(t, err)
	removed, err := delegated.UnlinkProvider(ctx, issued.User, links[0].ID)
	authPersistenceCheck(t, err)
	if !removed {
		t.Fatal("the selected password link was not removed")
	}
	if _, err := delegated.IssueTokenForLinkedProvider(ctx, "password", proof); !errors.Is(err, ErrCredentials) {
		t.Fatal("removed directory proof authenticated without enrollment")
	}
	remaining, err := delegated.ProvidersFor(ctx, issued.User)
	authPersistenceCheck(t, err)
	if len(remaining) != 1 || remaining[0].Provider != "alternate" {
		t.Fatal("removing the password link must preserve the alternate provider")
	}
}
