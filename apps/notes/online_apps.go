package notes

import (
	"context"
	"errors"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
)

const adminSessionAge = 15 * time.Minute

// OnlineApps holds the Notes host's database-backed policy for installation changes.
type OnlineApps struct {
	app   *HTTP
	id    string
	email string
}

// OnlineApps verifies that the selected administrator already exists and owns a verified email.
func (app *HTTP) OnlineApps(ctx context.Context, id, email string) (*OnlineApps, error) {
	policy := &OnlineApps{app: app, id: strings.TrimSpace(id), email: strings.TrimSpace(email)}
	if !db.ValidID(policy.id) {
		return nil, errors.New("online app management requires an APP_ADMIN_USER_ID user ULID")
	}
	user, found, err := app.users.FindUser(ctx, policy.id)
	if err != nil {
		return nil, err
	}
	if !found || !policy.allows(user) {
		return nil, errors.New("online app management requires a provisioned, verified administrator")
	}
	return policy, nil
}

// allows checks the configured account's current verified identity and optional email pin.
func (policy *OnlineApps) allows(user auth.User) bool {
	return user.ID == policy.id && !user.EmailVerifiedAt.IsZero() &&
		(policy.email == "" || strings.EqualFold(user.Email, policy.email))
}

// listApps reports the viewer's current capability and the admitted app catalogue.
func (app *HTTP) listApps(w http.ResponseWriter, request *http.Request, user auth.User) {
	w.Header().Set("Cache-Control", "private, no-store")
	items := []apps.Description{}
	if app.runtime != nil {
		var err error
		items, err = app.runtime.Describe(request.Context())
		if err != nil {
			writeManagementError(w, err)
			return
		}
	}
	canManage := false
	if app.appAdmin != nil && app.appAdmin.allows(user) {
		if cookie, err := request.Cookie(sessionCookie); err == nil {
			verified, err := app.users.AuthenticateRecent(request.Context(), cookie.Value, adminSessionAge)
			canManage = err == nil && app.appAdmin.allows(verified)
		}
	}
	reply(w, http.StatusOK, map[string]any{"apps": items, "canManage": canManage})
}

// Handler puts the management action outside admission to the ordinary Notes API.
func (policy *OnlineApps) Handler(host *apps.ManagedHost[http.Handler]) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/app-management/{id}/{action}", func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		origins := request.Header.Values("Origin")
		if len(origins) != 1 || origins[0] != policy.app.origin {
			writeError(w, http.StatusForbidden, "Request origin is not allowed.")
			return
		}
		cookie, err := request.Cookie(sessionCookie)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "Please sign in.")
			return
		}
		user, err := policy.app.users.AuthenticateRecent(request.Context(), cookie.Value, adminSessionAge)
		if errors.Is(err, auth.ErrSessionStale) || err == nil && !policy.allows(user) {
			writeError(w, http.StatusForbidden, "App management requires the configured administrator and a recent sign-in.")
			return
		}
		if err != nil {
			report(w, err)
			return
		}
		items, err := host.ManageDescription(request.Context(), apps.Action(request.PathValue("action")), request.PathValue("id"))
		if err != nil {
			writeManagementError(w, err)
			return
		}
		reply(w, http.StatusOK, map[string]any{"apps": items})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, request *http.Request) {
		handler, release, err := host.Acquire()
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Apps are changing. Try again shortly.")
			return
		}
		defer release()
		handler.ServeHTTP(w, request)
	})
	return mux
}

// writeManagementError returns a stable public error while retaining diagnostics in operator logs.
func writeManagementError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, apps.ErrInvalidAction):
		writeError(w, http.StatusBadRequest, "Unknown app action.")
	case errors.Is(err, apps.ErrUnknownApp):
		writeError(w, http.StatusNotFound, "App not found.")
	case errors.Is(err, apps.ErrManagementBusy), errors.Is(err, apps.ErrRuntimesPresent):
		writeError(w, http.StatusConflict, "App management requires one idle management operation and one running process.")
	case errors.Is(err, apps.ErrExpansionPending):
		writeError(w, http.StatusConflict, "Finish the pending app expansion before online management.")
	case errors.Is(err, apps.ErrRuntimeClosing), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "Apps are changing. Try again shortly.")
	default:
		log.Printf("Notes app management failed: %v", err)
		writeError(w, http.StatusInternalServerError, "App management failed.")
	}
}

// ManagedGeneration binds Notes routes and their socket lifetime to an admitted app runtime.
func (app *HTTP) ManagedGeneration(runtime *apps.Runtime) (apps.Generation[http.Handler], error) {
	configured, err := app.WithWorkspacePlugins(runtime)
	if err != nil {
		return apps.Generation[http.Handler]{}, err
	}
	configured = configured.WithBrowserClients(runtime)
	configured = configured.WithWorkspaceSummary(RunningWorkspaceSummary(runtime))
	if err := app.sockets.Resume(); err != nil {
		return apps.Generation[http.Handler]{}, err
	}
	return apps.Generation[http.Handler]{Runtime: runtime, Service: runtime.Handler(configured.Handler()), Quiesce: app.sockets.Pause}, nil
}

// Generation adds the verified administrator policy to each admitted Notes web generation.
func (policy *OnlineApps) Generation(runtime *apps.Runtime) (apps.Generation[http.Handler], error) {
	configured := *policy.app
	configured.appAdmin = policy
	return configured.ManagedGeneration(runtime)
}
