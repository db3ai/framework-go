package notes

import (
	"errors"
	"net/http"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/security"
)

// WithTwoFactor configures the cipher for the Notes authenticator and browser merge proofs.
func (app *HTTP) WithTwoFactor(cipher *security.Encryption) *HTTP {
	configured := *app
	configured.users = app.users.WithTwoFactor(cipher)
	configured.mergeCipher = cipher
	return &configured
}

// twoFactorStatus displays only the signed-in account's enrollment and unused-code count.
func (app *HTTP) twoFactorStatus(w http.ResponseWriter, request *http.Request, user auth.User) {
	status, err := app.users.TwoFactorStatus(request.Context(), user)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, status)
}

// startTwoFactor requires a freshly issued session before returning a private enrollment secret.
func (app *HTTP) startTwoFactor(w http.ResponseWriter, request *http.Request) {
	cookie, err := request.Cookie(sessionCookie)
	if err != nil {
		report(w, auth.ErrSession)
		return
	}
	user, err := app.users.AuthenticateRecent(request.Context(), cookie.Value, providerSessionAge)
	if errors.Is(err, auth.ErrSessionStale) {
		writeError(w, http.StatusUnauthorized, "Sign in again to set up two-factor sign-in.")
		return
	}
	if err != nil {
		report(w, err)
		return
	}
	setup, err := app.users.StartTwoFactor(request.Context(), user, "db3 Notes")
	if err != nil {
		reportFactor(w, err, http.StatusBadRequest)
		return
	}
	reply(w, http.StatusOK, setup)
}

// confirmTwoFactor confirms the pending secret and shows the recovery codes once.
func (app *HTTP) confirmTwoFactor(w http.ResponseWriter, request *http.Request, user auth.User) {
	code, ok := readFactorCode(w, request)
	if !ok {
		return
	}
	codes, err := app.users.ConfirmTwoFactor(request.Context(), user, code)
	if err != nil {
		reportFactor(w, err, http.StatusBadRequest)
		return
	}
	reply(w, http.StatusOK, map[string][]string{"recoveryCodes": codes})
}

// regenerateRecoveryCodes exchanges a current factor proof for replacement recovery codes.
func (app *HTTP) regenerateRecoveryCodes(w http.ResponseWriter, request *http.Request, user auth.User) {
	code, ok := readFactorCode(w, request)
	if !ok {
		return
	}
	codes, err := app.users.RegenerateRecoveryCodes(request.Context(), user, code)
	if err != nil {
		reportFactor(w, err, http.StatusBadRequest)
		return
	}
	reply(w, http.StatusOK, map[string][]string{"recoveryCodes": codes})
}

// disableTwoFactor removes an active authenticator after verifying the owner's proof.
func (app *HTTP) disableTwoFactor(w http.ResponseWriter, request *http.Request, user auth.User) {
	code, ok := readFactorCode(w, request)
	if !ok {
		return
	}
	if err := app.users.DisableTwoFactor(request.Context(), user, code); err != nil {
		reportFactor(w, err, http.StatusBadRequest)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// completeTwoFactor exchanges a verified one-time challenge and code for the usual cookie.
func (app *HTTP) completeTwoFactor(w http.ResponseWriter, request *http.Request) {
	var input struct {
		Challenge string `json:"challenge"`
		Code      string `json:"code"`
	}
	if !decode(w, request, &input) {
		return
	}
	if len(input.Challenge) < 20 || len(input.Challenge) > 1000 || len(input.Code) < 6 || len(input.Code) > 20 {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	session, err := app.users.CompleteTwoFactor(browserSessionContext(request), input.Challenge, input.Code)
	if err != nil {
		reportFactor(w, err, http.StatusUnauthorized)
		return
	}
	app.replySession(w, http.StatusOK, session)
}

// readFactorCode accepts only a bounded setup or recovery credential.
func readFactorCode(w http.ResponseWriter, request *http.Request) (string, bool) {
	var input struct {
		Code string `json:"code"`
	}
	if !decode(w, request, &input) {
		return "", false
	}
	if len(input.Code) < 6 || len(input.Code) > 20 {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return "", false
	}
	return input.Code, true
}

// writeFactorSignInError returns a pending challenge without minting a cookie.
func writeFactorSignInError(w http.ResponseWriter, err error) bool {
	var required *auth.TwoFactorRequired
	if errors.As(err, &required) {
		reply(w, http.StatusOK, map[string]string{"twoFactor": required.Challenge})
		return true
	}
	if errors.Is(err, auth.ErrTwoFactorUnavailable) {
		reportFactor(w, err, http.StatusUnauthorized)
		return true
	}
	return false
}

// reportFactor maps enrollment and verification errors without exposing credentials or key errors.
func reportFactor(w http.ResponseWriter, err error, codeStatus int) {
	switch {
	case errors.Is(err, auth.ErrTwoFactorCode), errors.Is(err, auth.ErrTwoFactorExpired):
		writeError(w, codeStatus, err.Error())
	case errors.Is(err, auth.ErrTwoFactorLimited):
		writeError(w, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, auth.ErrTwoFactorUnavailable):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, auth.ErrTwoFactorEnabled):
		writeError(w, http.StatusConflict, err.Error())
	default:
		report(w, err)
	}
}
