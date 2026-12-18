package notes

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/db3ai/framework-go/auth"
)

const mergePath = "/api/account/merge"
const mergeCookie = "db3_notes_merge"
const mergeProofLifetime = 5 * time.Minute
const mergeCredentialsError = "Sign in to an existing source account."

// mergeProof represents one short-lived action bound to the destination's session.
type mergeProof struct {
	Value     string `json:"value"`
	ExpiresAt int64  `json:"expiresAt"`
}

// mergeSettings shows the authenticated survivor and creates a bound Google nonce when enabled.
func (app *HTTP) mergeSettings(w http.ResponseWriter, request *http.Request) {
	destination, token, ok := app.requireMergeDestination(w, request)
	if !ok {
		return
	}
	var nonce *string
	if app.googleClientID != "" {
		sealed, err := app.sealMergeProof(token, "google", "")
		if err != nil {
			report(w, err)
			return
		}
		nonce = &sealed
	}
	reply(w, http.StatusOK, map[string]any{"destination": destination, "googleNonce": nonce})
}

// proveMergeSource verifies a second account without replacing the destination cookie.
func (app *HTTP) proveMergeSource(w http.ResponseWriter, request *http.Request) {
	destination, token, ok := app.requireMergeDestination(w, request)
	if !ok {
		return
	}
	request.Body = http.MaxBytesReader(w, request.Body, 32*1024)
	var input map[string]string
	if !decode(w, request, &input) {
		return
	}
	session, err := app.issueMergeSource(w, request, token, input)
	if err != nil {
		app.reportMergeProof(w, token, err)
		return
	}
	if session.Token == "" {
		return
	}
	if session.User.ID == destination.ID {
		_ = app.users.Logout(request.Context(), session.Token)
		writeError(w, http.StatusBadRequest, "Choose two different accounts.")
		return
	}
	sealed, err := app.sealMergeProof(token, "source", session.Token)
	if err == nil {
		err = app.releaseStagedSource(request)
	}
	if err != nil {
		_ = app.users.Logout(request.Context(), session.Token)
		report(w, err)
		return
	}
	app.setMergeCookie(w, sealed, int(mergeProofLifetime.Seconds()))
	reply(w, http.StatusOK, map[string]any{"source": session.User})
}

// issueMergeSource selects one bounded credential shape and uses an expiring Auth session.
func (app *HTTP) issueMergeSource(w http.ResponseWriter, request *http.Request, token string, input map[string]string) (auth.Session, error) {
	users, err := app.users.WithSessionLifetime(mergeProofLifetime)
	if err != nil {
		return auth.Session{}, err
	}
	ctx := request.Context()
	if len(input) == 2 {
		switch {
		case input["email"] != "" && input["password"] != "":
			primary := credentials{Email: input["email"], Password: input["password"]}
			if !primary.validate(w) {
				return auth.Session{}, nil
			}
			return users.Login(ctx, primary.Email, primary.Password)
		case input["credential"] != "" && input["nonce"] != "":
			if len(input["credential"]) > 16_384 || strings.TrimSpace(input["credential"]) == "" || len(input["nonce"]) > 2000 {
				break
			}
			if value, valid := app.openMergeProof(token, "google", input["nonce"]); !valid || value != "" || app.googleClientID == "" {
				return auth.Session{}, auth.ErrCredentials
			}
			proof, err := json.Marshal(map[string]string{"credential": input["credential"], "expectedNonce": input["nonce"]})
			if err != nil {
				return auth.Session{}, err
			}
			return users.IssueTokenForLinkedProvider(ctx, "google", proof)
		case input["challenge"] != "" && input["code"] != "":
			if len(input["challenge"]) > 2000 || len(input["code"]) < 6 || len(input["code"]) > 20 {
				break
			}
			challenge, valid := app.openMergeProof(token, "factor", input["challenge"])
			if !valid {
				writeError(w, http.StatusUnauthorized, "This verification has expired. Start again.")
				return auth.Session{}, nil
			}
			return users.CompleteTwoFactor(ctx, challenge, input["code"])
		}
	}
	writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
	return auth.Session{}, nil
}

// reportMergeProof wraps MFA in the same destination binding as the confirmed proof.
func (app *HTTP) reportMergeProof(w http.ResponseWriter, token string, failure error) {
	var factor *auth.TwoFactorRequired
	if errors.As(failure, &factor) {
		proof, err := app.sealMergeProof(token, "factor", factor.Challenge)
		if err != nil {
			report(w, err)
			return
		}
		reply(w, http.StatusOK, map[string]string{"twoFactor": proof})
		return
	}
	if errors.Is(failure, auth.ErrCredentials) || errors.Is(failure, auth.ErrProviderUnavailable) {
		writeError(w, http.StatusUnauthorized, mergeCredentialsError)
		return
	}
	reportFactor(w, failure, http.StatusUnauthorized)
}

// requireMergeDestination resolves the exact recent session before handling any credential.
func (app *HTTP) requireMergeDestination(w http.ResponseWriter, request *http.Request) (auth.User, string, bool) {
	cookie, err := request.Cookie(sessionCookie)
	if err != nil {
		reportAccountMerge(w, auth.ErrSession)
		return auth.User{}, "", false
	}
	destination, err := app.users.AuthenticateRecent(request.Context(), cookie.Value, providerSessionAge)
	if err != nil {
		reportAccountMerge(w, err)
		return auth.User{}, "", false
	}
	if app.mergeCipher == nil {
		writeError(w, http.StatusServiceUnavailable, "Browser account merging is unavailable.")
		return auth.User{}, "", false
	}
	return destination, cookie.Value, true
}

// cancelMerge revokes the temporary source bearer while preserving the primary session.
func (app *HTTP) cancelMerge(w http.ResponseWriter, request *http.Request) {
	if err := app.releaseStagedSource(request); err != nil {
		report(w, err)
		return
	}
	app.setMergeCookie(w, "", -1)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

// releaseStagedSource invalidates a previous proof on replacement or cancellation.
func (app *HTTP) releaseStagedSource(request *http.Request) error {
	if source := app.stagedMergeSource(request); source != "" {
		return app.users.Logout(request.Context(), source)
	}
	return nil
}

// stagedMergeSource opens a browser receipt issued to the current destination cookie.
func (app *HTTP) stagedMergeSource(request *http.Request) string {
	destination, destinationErr := request.Cookie(sessionCookie)
	proof, proofErr := request.Cookie(mergeCookie)
	if destinationErr != nil || proofErr != nil {
		return ""
	}
	value, _ := app.openMergeProof(destination.Value, "source", proof.Value)
	return value
}

// setMergeCookie only sends the proof to the merge API and keeps it unavailable to scripts.
func (app *HTTP) setMergeCookie(w http.ResponseWriter, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: mergeCookie, Value: value, Path: mergePath, MaxAge: maxAge,
		HttpOnly: true, Secure: app.secure, SameSite: http.SameSiteStrictMode,
	})
}

// sealMergeProof binds a single purpose and browser session to the existing application cipher.
func (app *HTTP) sealMergeProof(destination, purpose, value string) (string, error) {
	body := mergeProof{Value: value, ExpiresAt: time.Now().Add(mergeProofLifetime).UnixMilli()}
	return app.mergeCipher.EncryptJSON(body, []byte("db3.notes.merge.v1:"+purpose+":"+destination))
}

// openMergeProof refuses untrusted, repurposed or expired receipts.
func (app *HTTP) openMergeProof(destination, purpose, sealed string) (string, bool) {
	var proof mergeProof
	if app.mergeCipher == nil || len(sealed) > 2000 || app.mergeCipher.DecryptJSON(sealed, []byte("db3.notes.merge.v1:"+purpose+":"+destination), &proof) != nil {
		return "", false
	}
	return proof.Value, proof.ExpiresAt > time.Now().UnixMilli()
}
