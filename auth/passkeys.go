package auth

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"strings"
	"time"

	"github.com/db3ai/framework-go/security"
	"github.com/go-webauthn/webauthn/protocol"
	"github.com/go-webauthn/webauthn/webauthn"
)

// ErrPasskeysUnavailable identifies an application without a configured relying party.
var ErrPasskeysUnavailable = errors.New("passkeys are not set up for this app")

// ErrPasskey refuses an unknown, expired, mismatched or already used passkey proof.
var ErrPasskey = errors.New("that passkey did not work; try again")

// PasskeySettings names the relying party and its exact browser origin.
type PasskeySettings struct {
	Name   string
	Origin string
}

// PasskeyCeremony carries browser options and sealed ceremony state.
type PasskeyCeremony[Options any] struct {
	Options Options `json:"options"`
	State   string  `json:"state"`
}

// PasskeyProof is the browser's signed response and the server's sealed state.
type PasskeyProof struct {
	State    string          `json:"state"`
	Response json.RawMessage `json:"response"`
}

const passkeyLifetime = 5 * time.Minute

var (
	registerPasskeyContext = []byte("auth:passkey-register")
	signInPasskeyContext   = []byte("auth:passkey-sign-in")
)

type passkeyVerifier struct {
	rp     *webauthn.WebAuthn
	cipher *security.Encryption
	origin string
}

type sealedPasskeyCeremony struct {
	Session  webauthn.SessionData `json:"session"`
	IssuedAt int64                `json:"issuedAt"`
	Origin   string               `json:"origin"`
}

// WithPasskeys configures enrollment and sign-in with a persistent application key.
func (service *Service) WithPasskeys(settings PasskeySettings, cipher *security.Encryption) (*Service, error) {
	origin, err := url.Parse(settings.Origin)
	if err != nil || origin == nil || origin.Hostname() == "" || origin.User != nil ||
		origin.Scheme+"://"+origin.Host != settings.Origin || strings.TrimSpace(settings.Name) == "" || cipher == nil {
		return nil, ErrPasskeysUnavailable
	}
	loopback := origin.Hostname() == "localhost" || net.ParseIP(origin.Hostname()).IsLoopback()
	if origin.Scheme != "https" && !(origin.Scheme == "http" && loopback) {
		return nil, ErrPasskeysUnavailable
	}
	timeout := webauthn.TimeoutConfig{Enforce: true, Timeout: passkeyLifetime, TimeoutUVD: passkeyLifetime}
	rp, err := webauthn.New(&webauthn.Config{
		RPID: origin.Hostname(), RPDisplayName: settings.Name, RPOrigins: []string{settings.Origin},
		AttestationPreference:  protocol.PreferNoAttestation,
		AuthenticatorSelection: protocol.AuthenticatorSelection{UserVerification: protocol.VerificationRequired},
		Timeouts:               webauthn.TimeoutsConfig{Registration: timeout, Login: timeout},
	})
	if err != nil {
		return nil, err
	}
	configured := *service
	configured.passkeys = &passkeyVerifier{rp: rp, cipher: cipher, origin: settings.Origin}
	return &configured, nil
}

// PasskeysEnabled reports whether this host can issue and verify challenges.
func (service *Service) PasskeysEnabled() bool { return service.passkeys != nil }

// StartPasskeyRegistration prepares a discoverable, user-verified credential for a proven account.
func (service *Service) StartPasskeyRegistration(ctx context.Context, user User) (PasskeyCeremony[protocol.PublicKeyCredentialCreationOptions], error) {
	var result PasskeyCeremony[protocol.PublicKeyCredentialCreationOptions]
	if !service.PasskeysEnabled() {
		return result, ErrPasskeysUnavailable
	}
	if user.ID == "" {
		return result, ErrPasskey
	}
	saved, err := service.passkeyRecords(ctx, user.ID)
	if err != nil {
		return result, err
	}
	excluded := make([]protocol.CredentialDescriptor, 0, len(saved))
	for _, record := range saved {
		excluded = append(excluded, record.credential.Descriptor())
	}
	options, session, err := service.passkeys.rp.BeginRegistration(passkeyAccount{user: user, handle: []byte(user.ID)},
		webauthn.WithResidentKeyRequirement(protocol.ResidentKeyRequirementRequired), webauthn.WithExclusions(excluded))
	if err != nil {
		return result, err
	}
	result.Options = options.Response
	result.State, err = service.passkeys.seal(*session, registerPasskeyContext)
	return result, err
}

// RegisterPasskey verifies the owned enrollment and persists its public key.
func (service *Service) RegisterPasskey(ctx context.Context, user User, proof PasskeyProof, name string) (PasskeySummary, error) {
	state, err := service.passkeys.open(proof.State, registerPasskeyContext)
	if err != nil {
		return PasskeySummary{}, err
	}
	if user.ID == "" || string(state.Session.UserID) != user.ID {
		return PasskeySummary{}, ErrPasskey
	}
	parsed, err := protocol.ParseCredentialCreationResponseBytes(proof.Response)
	if err != nil {
		return PasskeySummary{}, ErrPasskey
	}
	credential, err := service.passkeys.rp.CreateCredential(passkeyAccount{user: user, handle: state.Session.UserID}, state.Session, parsed)
	if err != nil {
		return PasskeySummary{}, ErrPasskey
	}
	return service.savePasskey(ctx, user.ID, state.Session.UserID, *credential, name)
}

// PasskeySignInOptions starts email-free sign-in with a discoverable credential.
func (service *Service) PasskeySignInOptions() (PasskeyCeremony[protocol.PublicKeyCredentialRequestOptions], error) {
	var result PasskeyCeremony[protocol.PublicKeyCredentialRequestOptions]
	if !service.PasskeysEnabled() {
		return result, ErrPasskeysUnavailable
	}
	options, session, err := service.passkeys.rp.BeginDiscoverableLogin(webauthn.WithUserVerification(protocol.VerificationRequired))
	if err != nil {
		return result, err
	}
	result.Options = options.Response
	result.State, err = service.passkeys.seal(*session, signInPasskeyContext)
	return result, err
}

// VerifyPasskeySignIn consumes a verified one-time assertion and returns its current account.
func (service *Service) VerifyPasskeySignIn(ctx context.Context, proof PasskeyProof) (User, error) {
	return service.claimPasskeySignIn(ctx, proof, nil)
}

// IssueTokenForPasskey consumes a user-verified assertion and issues one ordinary session atomically.
func (service *Service) IssueTokenForPasskey(ctx context.Context, proof PasskeyProof) (Session, error) {
	var session Session
	_, err := service.claimPasskeySignIn(ctx, proof, func(tx *sql.Tx, user User) error {
		var err error
		session, err = service.insertSession(ctx, tx, user)
		return err
	})
	if err != nil {
		return Session{}, err
	}
	return session, nil
}

// claimPasskeySignIn verifies outside the transaction, then claims against the exact row and its owning account.
func (service *Service) claimPasskeySignIn(ctx context.Context, proof PasskeyProof, complete func(*sql.Tx, User) error) (User, error) {
	state, err := service.passkeys.open(proof.State, signInPasskeyContext)
	if err != nil {
		return User{}, err
	}
	parsed, err := protocol.ParseCredentialRequestResponseBytes(proof.Response)
	if err != nil {
		return User{}, ErrPasskey
	}
	record, err := service.passkeyRecordForCredential(ctx, parsed.RawID)
	if err != nil {
		return User{}, err
	}
	_, verified, err := service.passkeys.rp.ValidatePasskeyLogin(func(_, _ []byte) (webauthn.User, error) {
		return passkeyAccount{handle: record.handle, credentials: []webauthn.Credential{record.credential}}, nil
	}, state.Session, parsed)
	if err != nil || verified == nil || verified.Authenticator.CloneWarning {
		return User{}, ErrPasskey
	}
	next, err := json.Marshal(verified)
	if err != nil {
		return User{}, err
	}
	// A failed session insert rolls back the claim. Account locking also prevents an assertion
	// verified before a merge or removal from issuing a session for the former owner.
	tx, err := service.pool.BeginTx(ctx, nil)
	if err != nil {
		return User{}, err
	}
	defer tx.Rollback()
	owner, _, err := service.lockProviderAccount(ctx, tx, record.owner)
	if errors.Is(err, ErrSession) {
		return User{}, ErrPasskey
	}
	if err != nil {
		return User{}, err
	}
	result, err := tx.ExecContext(ctx, "UPDATE "+service.passkeyRelation()+`
		SET credential=?, last_challenge_at=?, last_used_at=UTC_TIMESTAMP(3)
		WHERE id=? AND user_id=? AND removed_at IS NULL AND last_challenge_at <=> ?
			AND (last_challenge_at IS NULL OR last_challenge_at < ?)`,
		next, state.IssuedAt, record.id, owner.ID, record.lastChallenge, state.IssuedAt)
	if err != nil {
		return User{}, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return User{}, err
	}
	if count != 1 {
		return User{}, ErrPasskey
	}
	if complete != nil {
		if err := complete(tx, owner); err != nil {
			return User{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return User{}, err
	}
	return owner, nil
}

// seal binds the challenge to this origin and the specific ceremony purpose.
func (verifier *passkeyVerifier) seal(session webauthn.SessionData, purpose []byte) (string, error) {
	return verifier.cipher.EncryptJSON(sealedPasskeyCeremony{Session: session, IssuedAt: time.Now().UnixMilli(), Origin: verifier.origin}, purpose)
}

// open accepts only live state sealed for the host's current origin and ceremony purpose.
func (verifier *passkeyVerifier) open(state string, purpose []byte) (sealedPasskeyCeremony, error) {
	var sealed sealedPasskeyCeremony
	if verifier == nil {
		return sealed, ErrPasskeysUnavailable
	}
	if len(state) > 2000 || verifier.cipher.DecryptJSON(state, purpose, &sealed) != nil {
		return sealed, ErrPasskey
	}
	age := time.Now().UnixMilli() - sealed.IssuedAt
	if sealed.Origin != verifier.origin || age < 0 || age > passkeyLifetime.Milliseconds() {
		return sealed, ErrPasskey
	}
	return sealed, nil
}

// passkeyAccount retains each credential's original authenticator handle during account merges.
type passkeyAccount struct {
	user        User
	handle      []byte
	credentials []webauthn.Credential
}

// WebAuthnID returns the opaque account handle saved by the authenticator.
func (account passkeyAccount) WebAuthnID() []byte { return account.handle }

// WebAuthnName supplies the username shown at enrollment.
func (account passkeyAccount) WebAuthnName() string { return account.user.Email }

// WebAuthnDisplayName supplies the human-readable account name.
func (account passkeyAccount) WebAuthnDisplayName() string { return account.user.Name }

// WebAuthnCredentials provides public keys only for the selected account and ceremony.
func (account passkeyAccount) WebAuthnCredentials() []webauthn.Credential { return account.credentials }
