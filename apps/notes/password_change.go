package notes

import (
	"net/http"
	"unicode/utf16"
)

// changePassword replaces the authenticated account's verified password and applies the browser session policy.
func (app *HTTP) changePassword(w http.ResponseWriter, request *http.Request) {
	caller, err := app.requestSession(request)
	if err != nil {
		report(w, err)
		return
	}
	var input struct {
		CurrentPassword string `json:"currentPassword"`
		Password        string `json:"password"`
	}
	if !readJSON(w, request, &input, 32<<10) ||
		input.CurrentPassword == "" || len(utf16.Encode([]rune(input.CurrentPassword))) > 200 ||
		len(utf16.Encode([]rune(input.Password))) < 12 || len(utf16.Encode([]rune(input.Password))) > 128 {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return
	}
	if app.renewPasswordSession {
		issued, changed, err := app.users.ChangePasswordAndCreateToken(browserSessionContext(request), caller, input.CurrentPassword, input.Password)
		if err != nil {
			reportProvider(w, err)
			return
		}
		if !changed {
			writeError(w, http.StatusUnauthorized, "Current password is incorrect.")
			return
		}
		app.setSession(w, issued)
		reply(w, http.StatusOK, map[string]bool{"ok": true, "sessionRenewed": true})
		return
	}
	changed, err := app.users.ChangePasswordProvider(request.Context(), caller.User, input.CurrentPassword, input.Password)
	if err != nil {
		reportProvider(w, err)
		return
	}
	if !changed {
		writeError(w, http.StatusUnauthorized, "Current password is incorrect.")
		return
	}
	app.clearSession(w)
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}
