package notes

import (
	"errors"
	"net/http"
	"strings"
	"unicode/utf16"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/security"
)

const passkeySettingsPath = "/api/account/passkeys"
const passkeySignInPath = "/api/login/passkey"

// WithPasskeys configures the browser's existing same-origin relying party.
func (app *HTTP) WithPasskeys(cipher *security.Encryption) (*HTTP, error) {
	if cipher == nil {
		return nil, errors.New("passkeys require a persistent APP_KEY")
	}
	users, err := app.users.WithPasskeys(auth.PasskeySettings{Name: "db3 Notes", Origin: app.origin}, cipher)
	if err != nil {
		return nil, err
	}
	configured := *app
	configured.users = users
	return &configured, nil
}

// mountPasskeys exposes credentials through the ordinary Notes account and session routes.
func (app *HTTP) mountPasskeys(mux *http.ServeMux, handleJSON func(string, int64, http.HandlerFunc)) {
	if !app.users.PasskeysEnabled() {
		return
	}
	mux.HandleFunc("GET "+passkeySettingsPath, app.requireUser(app.listPasskeys))
	handleJSON("POST "+passkeySettingsPath+"/options", notesBodyLimit, app.startPasskeyRegistration)
	handleJSON("POST "+passkeySettingsPath, notesBodyLimit, app.registerPasskey)
	handleJSON("POST "+passkeySettingsPath+"/{id}/rename", notesBodyLimit, app.requireUser(app.renamePasskey))
	mux.HandleFunc("POST "+passkeySettingsPath+"/{id}/remove", app.requireUser(app.removePasskey))
	handleJSON("POST "+passkeySignInPath+"/options", notesBodyLimit, app.startPasskeySignIn)
	handleJSON("POST "+passkeySignInPath, notesBodyLimit, app.signInWithPasskey)
}

// listPasskeys projects only the signed-in account's public credential inventory.
func (app *HTTP) listPasskeys(w http.ResponseWriter, request *http.Request, user auth.User) {
	passkeys, err := app.users.ListPasskeys(request.Context(), user)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string][]auth.PasskeySummary{"passkeys": passkeys})
}

// startPasskeyRegistration binds the enrollment prompt to a recent Notes session.
func (app *HTTP) startPasskeyRegistration(w http.ResponseWriter, request *http.Request) {
	user, ok := app.passkeyEnrollmentUser(w, request)
	if !ok {
		return
	}
	options, err := app.users.StartPasskeyRegistration(request.Context(), user)
	if err != nil {
		reportPasskey(w, err, http.StatusBadRequest)
		return
	}
	reply(w, http.StatusOK, options)
}

// registerPasskey rechecks recent authentication before saving the browser's credential.
func (app *HTTP) registerPasskey(w http.ResponseWriter, request *http.Request) {
	user, ok := app.passkeyEnrollmentUser(w, request)
	if !ok {
		return
	}
	proof, ok := readPasskeyProof(w, request)
	if !ok {
		return
	}
	passkey, err := app.users.RegisterPasskey(request.Context(), user, proof, "")
	if err != nil {
		reportPasskey(w, err, http.StatusBadRequest)
		return
	}
	reply(w, http.StatusOK, map[string]auth.PasskeySummary{"passkey": passkey})
}

// renamePasskey changes only the label of an active credential owned by this session.
func (app *HTTP) renamePasskey(w http.ResponseWriter, request *http.Request, user auth.User) {
	var input struct {
		Name string `json:"name"`
	}
	if !decode(w, request, &input) {
		return
	}
	if strings.TrimSpace(input.Name) == "" || len(utf16.Encode([]rune(input.Name))) > 120 {
		writeError(w, http.StatusBadRequest, "Give the passkey a name of up to 120 characters.")
		return
	}
	ok, err := app.users.RenamePasskey(request.Context(), user, request.PathValue("id"), input.Name)
	replyPasskeyManagement(w, ok, err)
}

// removePasskey revokes the account's selected credential.
func (app *HTTP) removePasskey(w http.ResponseWriter, request *http.Request, user auth.User) {
	ok, err := app.users.RemovePasskey(request.Context(), user, request.PathValue("id"))
	replyPasskeyManagement(w, ok, err)
}

// startPasskeySignIn asks the browser to select one of its discoverable credentials.
func (app *HTTP) startPasskeySignIn(w http.ResponseWriter, _ *http.Request) {
	options, err := app.users.PasskeySignInOptions()
	if err != nil {
		reportPasskey(w, err, http.StatusBadRequest)
		return
	}
	reply(w, http.StatusOK, options)
}

// signInWithPasskey returns the ordinary Notes session after verifying a signed assertion.
func (app *HTTP) signInWithPasskey(w http.ResponseWriter, request *http.Request) {
	proof, ok := readPasskeyProof(w, request)
	if !ok {
		return
	}
	session, err := app.users.IssueTokenForPasskey(browserSessionContext(request), proof)
	if err != nil {
		reportPasskey(w, err, http.StatusUnauthorized)
		return
	}
	app.replySession(w, http.StatusOK, session)
}

// passkeyEnrollmentUser applies the recent sign-in policy to both enrollment requests.
func (app *HTTP) passkeyEnrollmentUser(w http.ResponseWriter, request *http.Request) (auth.User, bool) {
	cookie, err := request.Cookie(sessionCookie)
	if err != nil {
		report(w, auth.ErrSession)
		return auth.User{}, false
	}
	user, err := app.users.AuthenticateRecent(request.Context(), cookie.Value, providerSessionAge)
	if errors.Is(err, auth.ErrSessionStale) {
		writeError(w, http.StatusUnauthorized, "Sign in again to add a passkey.")
		return auth.User{}, false
	}
	if err != nil {
		report(w, err)
		return auth.User{}, false
	}
	return user, true
}

// readPasskeyProof checks the transport envelope before invoking the WebAuthn verifier.
func readPasskeyProof(w http.ResponseWriter, request *http.Request) (auth.PasskeyProof, bool) {
	var proof auth.PasskeyProof
	if !decode(w, request, &proof) {
		return proof, false
	}
	if len(proof.State) < 20 || len(proof.State) > 2000 || len(proof.Response) == 0 || proof.Response[0] != '{' {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return proof, false
	}
	return proof, true
}

// replyPasskeyManagement keeps unavailable credentials private across accounts.
func replyPasskeyManagement(w http.ResponseWriter, ok bool, err error) {
	if err != nil {
		reportPasskey(w, err, http.StatusBadRequest)
		return
	}
	if !ok {
		writeError(w, http.StatusNotFound, "Passkey not found.")
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// reportPasskey maps a refused proof separately from an internal persistence error.
func reportPasskey(w http.ResponseWriter, err error, status int) {
	if errors.Is(err, auth.ErrPasskey) {
		writeError(w, status, "That passkey did not work. Try again.")
		return
	}
	report(w, err)
}
