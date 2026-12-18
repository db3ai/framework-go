package notes

import (
	"context"
	"net"
	"net/http"

	"github.com/db3ai/framework-go/auth"
)

// browserSessionContext supplies the user agent and transport peer to the Auth service.
func browserSessionContext(request *http.Request) context.Context {
	host, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil || net.ParseIP(host) == nil {
		host = ""
	}
	return auth.WithSessionOptions(request.Context(), auth.SessionOptions{
		IPAddress: host,
		UserAgent: request.UserAgent(),
	})
}

// requestSession authenticates the browser cookie and resolves its account and public session ID.
func (app *HTTP) requestSession(request *http.Request) (auth.AuthenticatedSession, error) {
	cookie, err := request.Cookie(sessionCookie)
	if err != nil {
		return auth.AuthenticatedSession{}, auth.ErrSession
	}
	return app.users.AuthenticateSession(browserSessionContext(request), cookie.Value)
}

// clearSession expires the host-only cookie with its original transport attributes.
func (app *HTTP) clearSession(w http.ResponseWriter) {
	cookie := app.cookie("")
	cookie.MaxAge = -1
	http.SetCookie(w, cookie)
}

// listSessions returns the active devices belonging to the signed-in account.
func (app *HTTP) listSessions(w http.ResponseWriter, request *http.Request) {
	current, err := app.requestSession(request)
	if err != nil {
		report(w, err)
		return
	}
	sessions, err := app.users.TokensFor(request.Context(), current.User)
	if err != nil {
		report(w, err)
		return
	}
	type device struct {
		auth.SessionData
		Current bool `json:"current"`
	}
	devices := make([]device, 0, len(sessions))
	for _, session := range sessions {
		devices = append(devices, device{SessionData: session, Current: current.ID == session.ID})
	}
	w.Header().Set("Cache-Control", "private, no-store")
	reply(w, http.StatusOK, map[string][]device{"sessions": devices})
}

// revokeSession signs out one other device owned by the authenticated account.
func (app *HTTP) revokeSession(w http.ResponseWriter, request *http.Request) {
	current, err := app.requestSession(request)
	if err != nil {
		report(w, err)
		return
	}
	id := request.PathValue("id")
	if id == current.ID {
		writeError(w, http.StatusBadRequest, "Use sign out to end this session.")
		return
	}
	revoked, err := app.users.RevokeToken(request.Context(), current.User, id)
	if err != nil {
		report(w, err)
		return
	}
	if !revoked {
		writeError(w, http.StatusNotFound, "Session not found.")
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// revokeAllSessions signs the account out everywhere and clears the calling cookie.
func (app *HTTP) revokeAllSessions(w http.ResponseWriter, request *http.Request) {
	current, err := app.requestSession(request)
	if err != nil {
		report(w, err)
		return
	}
	revoked, err := app.users.RevokeAllTokens(request.Context(), current.User)
	if err != nil {
		report(w, err)
		return
	}
	app.clearSession(w)
	reply(w, http.StatusOK, map[string]int64{"revoked": revoked})
}
