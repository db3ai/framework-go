package notes

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
)

const providerSessionAge = 15 * time.Minute

var providerParam = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// ConfigureSignIn admits password and optional Google providers through one host registry.
func (app *HTTP) ConfigureSignIn(policy auth.PasswordSuspensionOptions, google *auth.GoogleOptions) error {
	registry := auth.ProviderRegistry{"password": {Password: &auth.PasswordProviderConfig{Suspension: &policy}}}
	if google != nil {
		registry[auth.GoogleProvider] = auth.ProviderConfig{Google: google}
	}
	users, err := app.users.WithProviderRegistry(registry)
	if err != nil {
		return err
	}
	app.users = users
	app.googleClientID = ""
	if google != nil {
		for _, id := range google.ClientIDs {
			if primary := strings.TrimSpace(id); primary != "" {
				app.googleClientID = primary
				break
			}
		}
	}
	return nil
}

// WithProvider enables an explicitly configured verifier for the Notes application.
func (app *HTTP) WithProvider(driver auth.ProviderDriver) (*HTTP, error) {
	users, err := app.users.WithProvider(driver)
	if err != nil {
		return nil, err
	}
	configured := *app
	configured.users = users
	if google, ok := driver.(*auth.GoogleAuthProvider); ok {
		configured.googleClientID = google.ClientID()
	}
	return &configured, nil
}

// listProviders projects only the authenticated user's available sign-in methods.
func (app *HTTP) listProviders(w http.ResponseWriter, request *http.Request, user auth.User) {
	providers, err := app.users.ProvidersFor(request.Context(), user)
	if err != nil {
		reportProvider(w, err)
		return
	}
	view := map[string]any{"providers": providers}
	if app.renewPasswordSession {
		view["passwordChangeRenewsSession"] = true
	}
	reply(w, http.StatusOK, view)
}

// linkProvider requires a fresh session and verifies the proposed login method.
func (app *HTTP) linkProvider(w http.ResponseWriter, request *http.Request) {
	user, ok := app.recentProviderUser(w, request)
	if !ok {
		return
	}
	name := request.PathValue("provider")
	if !providerParam.MatchString(name) {
		reportProvider(w, auth.ErrProviderUnavailable)
		return
	}
	var provider auth.ProviderSummary
	var err error
	if name == "password" {
		var input struct {
			Password string `json:"password"`
		}
		if !decode(w, request, &input) {
			return
		}
		length := len(utf16.Encode([]rune(input.Password)))
		if length < 12 || length > 128 {
			writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
			return
		}
		provider, err = app.users.AddPasswordProvider(request.Context(), user, input.Password)
	} else {
		proof, valid := readProviderProof(w, request)
		if !valid {
			return
		}
		provider, err = app.users.LinkProvider(request.Context(), user, name, proof)
	}
	if err != nil {
		reportProvider(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"status": "linked", "provider": provider})
}

// unlinkProvider deletes only the recent session owner's selected sign-in method.
func (app *HTTP) unlinkProvider(w http.ResponseWriter, request *http.Request) {
	user, ok := app.recentProviderUser(w, request)
	if !ok {
		return
	}
	id := request.PathValue("id")
	if !db.ValidID(id) && !providerParam.MatchString(id) {
		reportProvider(w, auth.ErrProviderUnavailable)
		return
	}
	removed, err := app.users.UnlinkProvider(request.Context(), user, id)
	if err != nil {
		reportProvider(w, err)
		return
	}
	if !removed {
		reportProvider(w, auth.ErrProviderUnavailable)
		return
	}
	reply(w, http.StatusOK, map[string]string{"status": "unlinked", "id": id})
}

// signInWithProvider authorizes only the identity proved by a configured external driver.
func (app *HTTP) signInWithProvider(w http.ResponseWriter, request *http.Request) {
	name := request.PathValue("provider")
	if name == "password" || !providerParam.MatchString(name) {
		reportProvider(w, auth.ErrProviderUnavailable)
		return
	}
	proof, ok := readProviderProof(w, request)
	if !ok {
		return
	}
	session, err := app.users.IssueTokenForProvider(browserSessionContext(request), name, proof)
	if err != nil {
		if !writeFactorSignInError(w, err) {
			reportProvider(w, err)
		}
		return
	}
	app.replySession(w, http.StatusOK, session)
}

// recentProviderUser requires a valid cookie from a sign-in within the last fifteen minutes.
func (app *HTTP) recentProviderUser(w http.ResponseWriter, request *http.Request) (auth.User, bool) {
	cookie, err := request.Cookie(sessionCookie)
	if err != nil {
		report(w, auth.ErrSession)
		return auth.User{}, false
	}
	user, err := app.users.AuthenticateRecent(request.Context(), cookie.Value, providerSessionAge)
	if err != nil {
		reportProvider(w, err)
		return auth.User{}, false
	}
	return user, true
}

// readProviderProof passes only the bounded external credential to the configured driver.
func readProviderProof(w http.ResponseWriter, request *http.Request) (json.RawMessage, bool) {
	var input struct {
		Credential string `json:"credential"`
	}
	if !decode(w, request, &input) {
		return nil, false
	}
	if strings.TrimSpace(input.Credential) == "" || len(input.Credential) > 16_384 {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return nil, false
	}
	proof, _ := json.Marshal(input)
	return proof, true
}

// reportProvider removes account and provider identifiers from refusals.
func reportProvider(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, auth.ErrProviderUnavailable):
		writeError(w, http.StatusNotFound, "Sign-in provider not found.")
	case errors.Is(err, auth.ErrProviderLinked), errors.Is(err, auth.ErrEmailTaken):
		writeError(w, http.StatusConflict, "That sign-in provider could not be connected.")
	case errors.Is(err, auth.ErrLastProvider):
		writeError(w, http.StatusConflict, "Add another sign-in method before removing this one.")
	case errors.Is(err, auth.ErrCredentials):
		writeError(w, http.StatusUnauthorized, "The provider credential was not accepted.")
	case errors.Is(err, auth.ErrSessionStale):
		writeError(w, http.StatusUnauthorized, "Sign in again to manage sign-in providers.")
	default:
		report(w, err)
	}
}
