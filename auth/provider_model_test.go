package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/testdb"
)

// modeledProviderFixture supplies synthetic proofs for the shared provider-model contract.
type modeledProviderFixture struct {
	Name, Subject, LinkProof, RefreshProof, RejectedProof           string
	RejectedEnrollmentProof, RejectedEmail, LinkLabel, RefreshLabel string
	RejectedLabel, RaceProof, RaceSubject, RaceEmail                string
	AccountEmail                                                    string `json:"-"`
}

// Provider names the issuer used by the disposable test account.
func (fixture modeledProviderFixture) Provider() string { return fixture.Name }

// Verify provides only the metadata explicitly associated with a fixture proof.
func (fixture modeledProviderFixture) Verify(_ context.Context, input json.RawMessage) (*ProviderProfile, error) {
	var proof string
	if json.Unmarshal(input, &proof) != nil {
		return nil, nil
	}
	profile := ProviderProfile{Subject: fixture.Subject, Email: fixture.AccountEmail}
	switch proof {
	case fixture.LinkProof:
		profile.Label = fixture.LinkLabel
	case fixture.RefreshProof:
		profile.Label = fixture.RefreshLabel
	case fixture.RejectedProof:
		profile.Label = fixture.RejectedLabel
	case fixture.RejectedEnrollmentProof:
		profile.Subject, profile.Email, profile.Label = fixture.RejectedEmail, fixture.RejectedEmail, fixture.RejectedLabel
	case fixture.RaceProof:
		profile.Subject, profile.Email, profile.Label = fixture.RaceSubject, fixture.RaceEmail, fixture.LinkLabel
	default:
		return nil, nil
	}
	return &profile, nil
}

// TestSharedAuthProviderModel covers app fields and rejected writes across normal Auth transitions.
func TestSharedAuthProviderModel(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the provider model fixture")
	}
	body, err := os.ReadFile(filepath.Join(contracts, "fixtures", "auth-provider-model-v1.json"))
	authPersistenceCheck(t, err)
	var fixture struct {
		Version             int
		Table               string
		Identity            struct{ Name, Email, Password string }
		ReplacementPassword string
		OtherIdentity       string
		Labels              struct{ Linked, Used string }
		Provider            modeledProviderFixture
	}
	authPersistenceCheck(t, json.Unmarshal(body, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unknown provider model fixture")
	}
	p := fixture.Provider
	p.AccountEmail = fixture.Identity.Email
	onLink, onUse := strings.TrimSpace(fixture.Labels.Linked), strings.TrimSpace(fixture.Labels.Used)
	ctx := t.Context()
	pool := testdb.Open(t, "auth_provider")
	rejected := errors.New("Notes provider model rejected the write")
	rejectPasswordWrite := false
	model, err := DefineProviderModel(ProviderModelOptions{
		Table: fixture.Table,
		Fields: []db.Field{db.Text("auditLabel", db.TextOptions{
			Column: "audit_label", Required: true, Trim: true, Max: 64,
		}).Hidden()},
		BeforeSave: func(_ context.Context, record *db.Record) error {
			label := fixture.Labels.Linked
			if used, _ := record.Value("lastLoginAt"); used != nil {
				label = fixture.Labels.Used
			}
			if err := record.Set("auditLabel", label); err != nil {
				return err
			}
			provider, _ := record.Value("provider")
			description, _ := record.Value("label")
			if description == p.RejectedLabel || provider == "password" && rejectPasswordWrite {
				return rejected
			}
			return nil
		},
	})
	authPersistenceCheck(t, err)
	open := func() *Service {
		t.Helper()
		service, err := New(pool, time.Hour)
		authPersistenceCheck(t, err)
		service, err = service.WithPersistenceTables(PersistenceTables{Providers: fixture.Table})
		authPersistenceCheck(t, err)
		service, err = service.WithProviderModel(model)
		authPersistenceCheck(t, err)
		service, err = service.WithProvider(p)
		authPersistenceCheck(t, err)
		return service
	}
	proof := func(value string) json.RawMessage {
		t.Helper()
		encoded, err := json.Marshal(value)
		authPersistenceCheck(t, err)
		return encoded
	}
	service := open()
	authPersistenceCheck(t, service.Migrate(ctx))
	_, err = pool.ExecContext(ctx, "ALTER TABLE "+authRelation(fixture.Table)+" ADD COLUMN audit_label VARCHAR(64) NOT NULL")
	authPersistenceCheck(t, err)
	issued, err := service.Register(ctx, fixture.Identity.Name, fixture.Identity.Email, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	list, err := service.ProvidersFor(ctx, issued.User)
	authPersistenceCheck(t, err)
	if len(list) != 1 || list[0].Provider != "password" {
		t.Fatal("registration did not create a password provider")
	}
	passwordID := list[0].ID
	read := func(id string) *db.Record {
		t.Helper()
		record, err := service.ProviderRecord(ctx, issued.User, id)
		authPersistenceCheck(t, err)
		return record
	}
	credential := read(passwordID)
	audit, _ := credential.Value("auditLabel")
	matched, err := credential.VerifyPassword(ctx, "password", fixture.Identity.Password)
	authPersistenceCheck(t, err)
	if audit != onLink || !matched {
		t.Fatal("registration did not save private fields and the verified credential")
	}
	if _, exposed := credential.Project()["password"]; exposed {
		t.Fatal("provider projection exposed the password field")
	}
	linked, err := service.LinkProvider(ctx, issued.User, p.Name, proof(p.LinkProof))
	authPersistenceCheck(t, err)
	initial := read(linked.ID)
	audit, _ = initial.Value("auditLabel")
	last, _ := initial.Value("lastLoginAt")
	if audit != onLink || last != nil {
		t.Fatal("link should save the app field and leave sign-in time absent")
	}
	if _, exposed := initial.Project()["auditLabel"]; exposed {
		t.Fatal("provider projection exposed the private application field")
	}
	_, err = service.ProviderRecord(ctx, User{ID: fixture.OtherIdentity}, linked.ID)
	if !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("provider lookup must be account scoped: %v", err)
	}
	service = open()

	refreshed, err := service.IssueTokenForProvider(ctx, p.Name, proof(p.RefreshProof))
	authPersistenceCheck(t, err)
	used := read(linked.ID)
	audit, _ = used.Value("auditLabel")
	label, _ := used.Value("label")
	last, _ = used.Value("lastLoginAt")
	if refreshed.User.ID != issued.User.ID || audit != onUse || label != p.RefreshLabel || last == nil {
		t.Fatal("external sign-in did not save the normalized app data on the original link")
	}
	_, err = service.IssueTokenForProvider(ctx, p.Name, proof(p.RejectedProof))
	if !errors.Is(err, rejected) {
		t.Fatalf("expected rejected refresh: %v", err)
	}
	refused := read(linked.ID)
	recoveredLabel, _ := refused.Value("label")
	recoveredTime, _ := refused.Value("lastLoginAt")
	if recoveredLabel != label || recoveredTime != last {
		t.Fatal("rejected refresh changed the stored provider")
	}
	_, err = service.IssueTokenForProvider(ctx, p.Name, proof(p.RejectedEnrollmentProof))
	if !errors.Is(err, rejected) {
		t.Fatalf("expected rejected enrollment: %v", err)
	}
	var rejectedAccounts int
	authPersistenceCheck(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+service.identityRelation()+" WHERE email=?", p.RejectedEmail).Scan(&rejectedAccounts))
	if rejectedAccounts != 0 {
		t.Fatal("rejected link left an unverified account")
	}

	signedIn, err := service.Login(ctx, fixture.Identity.Email, fixture.Identity.Password)
	authPersistenceCheck(t, err)
	audit, _ = read(passwordID).Value("auditLabel")
	if signedIn.User.ID != issued.User.ID || audit != onUse {
		t.Fatal("password sign-in did not run the provider model")
	}
	rejectPasswordWrite = true
	changed, err := service.ChangePasswordProvider(ctx, issued.User, fixture.Identity.Password, fixture.ReplacementPassword)
	if changed || !errors.Is(err, rejected) {
		t.Fatalf("expected rejected password change: %v", err)
	}
	rejectPasswordWrite = false
	matched, err = read(passwordID).VerifyPassword(ctx, "password", fixture.Identity.Password)
	authPersistenceCheck(t, err)
	if !matched {
		t.Fatal("failed change replaced the persisted verifier")
	}
	_, err = service.Authenticate(ctx, signedIn.Token)
	authPersistenceCheck(t, err)
	changed, err = service.ChangePasswordProvider(ctx, issued.User, fixture.Identity.Password, fixture.ReplacementPassword)
	authPersistenceCheck(t, err)
	matched, err = read(passwordID).VerifyPassword(ctx, "password", fixture.ReplacementPassword)
	authPersistenceCheck(t, err)
	if !changed || !matched {
		t.Fatal("successful change did not bind the replacement verifier")
	}
	_, err = service.Authenticate(ctx, signedIn.Token)
	if !errors.Is(err, ErrSession) {
		t.Fatalf("successful change left the old session active: %v", err)
	}

	reset, err := service.CreatePasswordResetToken(ctx, issued.User)
	authPersistenceCheck(t, err)
	recovery := ResetPasswordInput{Token: reset.Token, Password: fixture.Identity.Password}
	rejectPasswordWrite = true
	_, err = service.ResetPassword(ctx, recovery)
	if !errors.Is(err, rejected) {
		t.Fatalf("expected rejected recovery: %v", err)
	}
	rejectPasswordWrite = false
	usable, err := service.IsPasswordResetTokenUsable(ctx, issued.User, reset.Token)
	authPersistenceCheck(t, err)
	matched, err = read(passwordID).VerifyPassword(ctx, "password", fixture.ReplacementPassword)
	authPersistenceCheck(t, err)
	if !usable || !matched {
		t.Fatal("rejected recovery changed the verifier or consumed the proof")
	}
	recovered, err := service.ResetPassword(ctx, recovery)
	authPersistenceCheck(t, err)
	usable, err = service.IsPasswordResetTokenUsable(ctx, issued.User, reset.Token)
	authPersistenceCheck(t, err)
	if recovered.ID != issued.User.ID || usable {
		t.Fatal("successful recovery did not consume the verified proof")
	}

	type raceResult struct {
		session Session
		err     error
	}
	result := make(chan raceResult, 2)
	raceProof := proof(p.RaceProof)
	for range 2 {
		go func() {
			session, err := service.IssueTokenForProvider(ctx, p.Name, raceProof)
			result <- raceResult{session, err}
		}()
	}
	first, second := <-result, <-result
	authPersistenceCheck(t, first.err)
	authPersistenceCheck(t, second.err)
	if first.session.User.ID != second.session.User.ID {
		t.Fatal("concurrent proof created multiple accounts")
	}
	var rows int
	authPersistenceCheck(t, pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+authRelation(fixture.Table)+" WHERE provider=? AND subject=?", p.Name, []byte(p.RaceSubject)).Scan(&rows))
	if rows != 1 {
		t.Fatal("expected one link for the concurrently verified subject")
	}
}
