package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/security"
)

// mergeFixtureProvider simulates only verification by an external issuer.
type mergeFixtureProvider string

// Provider identifies the issuer's namespace.
func (provider mergeFixtureProvider) Provider() string { return string(provider) }

// Verify decodes the fixture's explicitly selected external subject and email.
func (mergeFixtureProvider) Verify(_ context.Context, proof json.RawMessage) (*ProviderProfile, error) {
	var profile ProviderProfile
	if err := json.Unmarshal(proof, &profile); err != nil {
		return nil, err
	}
	return &profile, nil
}

// TestAccountMergeContract checks two-account authorization, SQL rollback, provider ownership and deletion.
func TestAccountMergeContract(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared merge case")
	}
	content, err := os.ReadFile(filepath.Join(root, "fixtures", "account-merge-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	type account struct{ Name, Email, Password string }
	var spec struct {
		Version, MaxAgeMS                                           int
		Source, Destination, Extra                                  account
		NoteID, Attachment, TransferProvider, TransferSubject       string
		ConflictingProvider, ConflictingSubject, DestinationSubject string
	}
	if err := json.Unmarshal(content, &spec); err != nil || spec.Version != 1 {
		t.Fatalf("invalid account merge fixture: %v", err)
	}
	ctx := t.Context()
	pool := testdb.Open(t, "auth_merge")
	service, err := New(pool, time.Hour)
	mergeCheck(t, err)
	service, err = service.WithProvider(mergeFixtureProvider(spec.TransferProvider))
	mergeCheck(t, err)
	service, err = service.WithProvider(mergeFixtureProvider(spec.ConflictingProvider))
	mergeCheck(t, err)
	key, err := security.GenerateKey()
	mergeCheck(t, err)
	cipher, err := security.EncryptionFromKey(key)
	mergeCheck(t, err)
	service = service.WithTwoFactor(cipher)
	mergeCheck(t, service.Migrate(ctx))
	source, err := service.Register(ctx, spec.Source.Name, spec.Source.Email, spec.Source.Password)
	mergeCheck(t, err)
	into, err := service.Register(ctx, spec.Destination.Name, spec.Destination.Email, spec.Destination.Password)
	mergeCheck(t, err)
	extra, err := service.Register(ctx, spec.Extra.Name, spec.Extra.Email, spec.Extra.Password)
	mergeCheck(t, err)

	proof := mergeProviderProof(t, spec.TransferSubject, source.User.Email)
	_, err = service.LinkProvider(ctx, source.User, spec.TransferProvider, proof)
	mergeCheck(t, err)
	_, err = service.LinkProvider(ctx, source.User, spec.ConflictingProvider, mergeProviderProof(t, spec.ConflictingSubject, source.User.Email))
	mergeCheck(t, err)
	_, err = service.LinkProvider(ctx, into.User, spec.ConflictingProvider, mergeProviderProof(t, spec.DestinationSubject, into.User.Email))
	mergeCheck(t, err)
	_, err = service.LinkProvider(ctx, into.User, spec.ConflictingProvider, mergeProviderProof(t, spec.ConflictingSubject, source.User.Email))
	var conflict *ProviderLinkedError
	if !errors.As(err, &conflict) || !errors.Is(err, ErrProviderLinked) ||
		conflict.UserID != source.User.ID || conflict.Provider != spec.ConflictingProvider || conflict.ProviderUserID != spec.ConflictingSubject {
		t.Fatalf("verified provider conflict did not identify the source: %v", err)
	}
	secondary, err := service.IssueTokenForProvider(ctx, spec.TransferProvider, proof)
	mergeCheck(t, err)
	reset, err := service.CreatePasswordResetToken(ctx, source.User)
	mergeCheck(t, err)
	setup, err := service.StartTwoFactor(ctx, source.User, "db3 merge")
	mergeCheck(t, err)
	code, err := TOTPCode(setup.Secret, time.Now().Unix()/30)
	mergeCheck(t, err)
	codes, err := service.ConfirmTwoFactor(ctx, source.User, code)
	mergeCheck(t, err)
	_, err = pool.ExecContext(ctx, `CREATE TABLE merge_notes(
		id VARCHAR(64) PRIMARY KEY, owner_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		FOREIGN KEY(owner_id) REFERENCES db3_go_users(id) ON DELETE CASCADE) ENGINE=InnoDB`)
	mergeCheck(t, err)
	_, err = pool.ExecContext(ctx, `CREATE TABLE merge_attachments(
		note_id VARCHAR(64) PRIMARY KEY, content TEXT NOT NULL,
		FOREIGN KEY(note_id) REFERENCES merge_notes(id) ON DELETE CASCADE) ENGINE=InnoDB`)
	mergeCheck(t, err)
	_, err = pool.ExecContext(ctx, "INSERT INTO merge_notes (id,owner_id) VALUES (?,?)", spec.NoteID, source.User.ID)
	mergeCheck(t, err)
	_, err = pool.ExecContext(ctx, "INSERT INTO merge_attachments (note_id,content) VALUES (?,?)", spec.NoteID, spec.Attachment)
	mergeCheck(t, err)

	// The callback uses the actual transaction and mutates private data before the intentional failure.
	move := func(ctx context.Context, tx *sql.Tx, fromID, intoID string) error {
		_, err := tx.ExecContext(ctx, "UPDATE merge_notes SET owner_id=? WHERE owner_id=?", intoID, fromID)
		return err
	}
	proofs := MergeSessions{SourceToken: extra.Token, DestinationToken: into.Token, MaxAge: time.Duration(spec.MaxAgeMS) * time.Millisecond}
	if err := service.MergeUsers(ctx, source.User.ID, into.User, MergeUsersOptions{MoveData: move, Sessions: &proofs}); !errors.Is(err, ErrSession) {
		t.Fatalf("wrong source account proof: %v", err)
	}
	_, err = pool.ExecContext(ctx, "UPDATE db3_go_sessions SET issued_at=UTC_TIMESTAMP(6)-INTERVAL 1 HOUR WHERE user_id=?", source.User.ID)
	mergeCheck(t, err)
	proofs.SourceToken = source.Token
	if err := service.MergeUsers(ctx, source.User.ID, into.User, MergeUsersOptions{MoveData: move, Sessions: &proofs}); !errors.Is(err, ErrSessionStale) {
		t.Fatalf("stale session refused with %v", err)
	}
	_, err = service.IssueTokenForProvider(ctx, spec.TransferProvider, proof)
	challenge := requireMergeFactor(t, err)
	proofs.SourceToken = challenge
	if err := service.MergeUsers(ctx, source.User.ID, into.User, MergeUsersOptions{MoveData: move, Sessions: &proofs}); !errors.Is(err, ErrSession) {
		t.Fatalf("the pending factor authenticated as a session: %v", err)
	}
	fresh, err := service.CompleteTwoFactor(ctx, challenge, codes[0])
	mergeCheck(t, err)
	_, err = service.Login(ctx, source.User.Email, spec.Source.Password)
	pending := requireMergeFactor(t, err)
	proofs.SourceToken = fresh.Token
	rollback := errors.New("the note could not move")
	err = service.MergeUsers(ctx, source.User.ID, into.User, MergeUsersOptions{Sessions: &proofs, MoveData: func(ctx context.Context, tx *sql.Tx, fromID, intoID string) error {
		if err := move(ctx, tx, fromID, intoID); err != nil {
			return err
		}
		return rollback
	}})
	if !errors.Is(err, rollback) {
		t.Fatalf("expected application rollback, got %v", err)
	}
	mergeCheck(t, assertMergeAttachment(ctx, pool, source.User.ID, spec.NoteID, spec.Attachment))
	_, err = service.Authenticate(ctx, source.Token)
	mergeCheck(t, err)

	entered, resume, first, second := make(chan struct{}), make(chan struct{}), make(chan error, 1), make(chan error, 1)
	go func() {
		first <- service.MergeUsers(ctx, source.User.ID, into.User, MergeUsersOptions{Sessions: &proofs, MoveData: func(ctx context.Context, tx *sql.Tx, fromID, intoID string) error {
			close(entered)
			<-resume
			return move(ctx, tx, fromID, intoID)
		}})
	}()
	select {
	case <-entered:
	case err := <-first:
		t.Fatalf("destination could not reserve the merge: %v", err)
	}
	go func() {
		competing := MergeSessions{SourceToken: fresh.Token, DestinationToken: extra.Token, MaxAge: proofs.MaxAge}
		second <- service.MergeUsers(ctx, source.User.ID, extra.User, MergeUsersOptions{Sessions: &competing, MoveData: move})
	}()
	close(resume)
	mergeCheck(t, <-first)
	if err := <-second; !errors.Is(err, ErrSession) {
		t.Fatalf("the second merge claimed a removed account: %v", err)
	}
	mergeCheck(t, assertMergeAttachment(ctx, pool, into.User.ID, spec.NoteID, spec.Attachment))
	for _, token := range []string{source.Token, secondary.Token, fresh.Token} {
		if _, err := service.Authenticate(ctx, token); !errors.Is(err, ErrSession) {
			t.Fatalf("source session remained usable: %v", err)
		}
	}
	kept, err := service.Authenticate(ctx, into.Token)
	mergeCheck(t, err)
	if kept != into.User {
		t.Fatal("destination identity changed")
	}
	_, err = service.Login(ctx, into.User.Email, spec.Destination.Password)
	mergeCheck(t, err)
	if _, err := service.Login(ctx, source.User.Email, spec.Source.Password); !errors.Is(err, ErrCredentials) {
		t.Fatalf("source password remained usable: %v", err)
	}
	if _, err := service.ResetPassword(ctx, ResetPasswordInput{Token: reset.Token, Password: spec.Source.Password}); !errors.Is(err, ErrPasswordReset) {
		t.Fatalf("source recovery link remained usable: %v", err)
	}
	if _, err := service.CompleteTwoFactor(ctx, pending, codes[1]); !errors.Is(err, ErrTwoFactorExpired) {
		t.Fatalf("source factor challenge remained usable: %v", err)
	}
	moved, err := service.IssueTokenForProvider(ctx, spec.TransferProvider, proof)
	mergeCheck(t, err)
	keptLink, err := service.findProviderOwner(ctx, spec.ConflictingProvider, spec.DestinationSubject)
	mergeCheck(t, err)
	removedLink, err := service.findProviderOwner(ctx, spec.ConflictingProvider, spec.ConflictingSubject)
	mergeCheck(t, err)
	if moved.User.ID != into.User.ID || keptLink != into.User.ID || removedLink != "" {
		t.Fatal("external provider ownership did not follow the merge contract")
	}
}

// requireMergeFactor extracts a pending source proof without treating it as a bearer session.
func requireMergeFactor(t *testing.T, err error) string {
	t.Helper()
	var challenge *TwoFactorRequired
	if !errors.As(err, &challenge) {
		t.Fatalf("an authenticator challenge was required: %v", err)
	}
	return challenge.Challenge
}

// assertMergeAttachment reads a surviving attachment through its owner's stable note ID.
func assertMergeAttachment(ctx context.Context, pool *sql.DB, owner, note, expected string) error {
	var content string
	if err := pool.QueryRowContext(ctx, "SELECT content FROM merge_attachments JOIN merge_notes ON note_id=id WHERE id=? AND owner_id=?", note, owner).Scan(&content); err != nil {
		return err
	}
	if content != expected {
		return errors.New("attachment content changed")
	}
	return nil
}

// mergeProviderProof encodes a simulated upstream identity response.
func mergeProviderProof(t *testing.T, subject, email string) json.RawMessage {
	t.Helper()
	proof, err := json.Marshal(ProviderProfile{Subject: subject, Email: email, Name: "External account"})
	mergeCheck(t, err)
	return proof
}

// mergeCheck terminates the fixture on an unexpected database or authentication error.
func mergeCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
