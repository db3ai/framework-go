package notes

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"net/http"
	"strings"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/browser"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

const workspacePluginID = "workspace_notes"

//go:embed web/notes/workspace-memo.mjs
var workspaceMemoClient string

var workspaceSchema = migrations.MustDefine("apps/notes/workspaces", []migrations.Migration{{
	ID:    "20261212151800_note_workspaces",
	Phase: migrations.Expand,
	Up: []string{`CREATE TABLE notes_workspaces (
		id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
		owner CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
		name VARCHAR(80) NOT NULL,
		memo TEXT NOT NULL
	) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4`},
}, {
	ID:    "20261214114000_workspace_integration_settings",
	Phase: migrations.Expand,
	Up:    []string{"ALTER TABLE notes_workspaces ADD COLUMN IF NOT EXISTS integration_settings LONGTEXT NULL"},
}}, migrations.RequireTable("notes_workspaces", "id owner name memo integration_settings"))

// AppCatalogue declares the installable Notes features for maintenance and runtime startup.
func AppCatalogue() []apps.Definition {
	routes := make([]apps.RouteDescription, 0, 2)
	for _, entry := range workspaceRouteContracts() {
		routes = append(routes, apps.RouteDescription{Method: entry.Method, Path: apps.RoutePattern(entry, "")})
	}
	builtIn := []apps.Definition{WorkspaceSummaryApp(), ReviewLabelsApp(), {
		Manifest: apps.Manifest{ID: workspacePluginID, Name: "Workspace Notes", Version: "1.0.0", APIVersion: 1,
			Description: "A private memo per workspace.", Navigation: []apps.AppMenuItem{{ID: "memo", Label: "Memo", Path: ""}},
			Plugin: &apps.PluginSpec{Scope: "organization"}},
		Routes: routes,
		Client: browser.MustBundle(browser.Declaration{
			Entry: "memo.mjs", Navigation: []browser.NavigationItem{{ID: "memo", Label: "Memo", Path: ""}},
		}, map[string]string{"memo.mjs": workspaceMemoClient}),
	}}
	return append(builtIn, packagedApps()...)
}

// WithWorkspacePlugins binds Notes' authenticated workspace routes to the request runtime.
func (app *HTTP) WithWorkspacePlugins(runtime *apps.Runtime) (*HTTP, error) {
	plugins, err := apps.NewPlugins(runtime, apps.PluginOptions{})
	if err != nil {
		return nil, err
	}
	configured := *app
	configured.workspacePlugins = plugins
	configured.queuedAI, err = configured.noteQueue()
	if err != nil {
		return nil, err
	}
	return &configured, nil
}

// mountWorkspaces exposes a host-owned workspace directory and its optional memo feature.
func (app *HTTP) mountWorkspaces(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/note-workspaces", app.requireUser(app.listWorkspaces))
	mux.HandleFunc("POST /api/note-workspaces", app.requireUser(app.createWorkspace))
	mux.HandleFunc("GET /api/note-workspaces/{organization}/plugin", app.requireUser(app.workspaceSwitch))
	mux.HandleFunc("PUT /api/note-workspaces/{organization}/plugin", app.requireUser(app.workspaceSwitch))
	mux.HandleFunc("GET /api/note-workspaces/{organization}/memo", app.requireUser(app.workspaceMemo))
	mux.HandleFunc("PUT /api/note-workspaces/{organization}/memo", app.requireUser(app.workspaceMemo))
	app.mountWorkspaceIntegration(mux)
	app.mountWorkspaceRouteReference(mux)
	app.mountWorkspaceFiles(mux)
	app.mountWorkspaceAssistants(mux)
}

// listWorkspaces supplies the signed-in account's choices for the feature panel.
func (app *HTTP) listWorkspaces(w http.ResponseWriter, r *http.Request, actor auth.User) {
	w.Header().Set("Cache-Control", "private, no-store")
	rows, err := app.pool.QueryContext(r.Context(), "SELECT id,name FROM notes_workspaces WHERE owner=? ORDER BY name,id", actor.ID)
	if err != nil {
		report(w, err)
		return
	}
	defer rows.Close()
	workspaces := make([]map[string]string, 0)
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			report(w, err)
			return
		}
		workspaces = append(workspaces, map[string]string{"id": id, "name": name})
	}
	if err := rows.Err(); err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"workspaces": workspaces})
}

// createWorkspace stores a scope owned by the current Notes account.
func (app *HTTP) createWorkspace(w http.ResponseWriter, r *http.Request, actor auth.User) {
	var body struct {
		Name string `json:"name"`
	}
	if !decode(w, r, &body) {
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" || len(name) > 80 {
		writeError(w, http.StatusBadRequest, "Enter a workspace name.")
		return
	}
	id, err := db.NewID()
	if err == nil {
		_, err = app.pool.ExecContext(r.Context(), "INSERT INTO notes_workspaces (id,owner,name,memo) VALUES (?,?,?,'')", id, actor.ID, name)
	}
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusCreated, map[string]any{"workspace": map[string]string{"id": id, "name": name}})
}

// ownedWorkspace verifies host access before revealing any scoped activation information.
func (app *HTTP) ownedWorkspace(w http.ResponseWriter, r *http.Request, actor auth.User) (apps.PluginScope, bool) {
	id := r.PathValue("organization")
	if !db.ValidID(id) {
		writeError(w, http.StatusNotFound, "Workspace not found.")
		return apps.PluginScope{}, false
	}
	found, err := app.workspaceOwned(r.Context(), id, actor.ID)
	if err != nil {
		report(w, err)
		return apps.PluginScope{}, false
	}
	if !found {
		writeError(w, http.StatusNotFound, "Workspace not found.")
		return apps.PluginScope{}, false
	}
	return apps.PluginScope{Type: "organization", ID: id}, true
}

// workspaceOwned checks the same current owner relationship for HTTP and agent workers.
func (app *HTTP) workspaceOwned(ctx context.Context, id, actor string) (bool, error) {
	var found bool
	err := app.pool.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM notes_workspaces WHERE id=? AND owner=?)", id, actor).Scan(&found)
	return found, err
}

// workspaceSwitch reads or changes the plugin switch after verifying the workspace owner.
func (app *HTTP) workspaceSwitch(w http.ResponseWriter, r *http.Request, actor auth.User) {
	scope, allowed := app.ownedWorkspace(w, r, actor)
	if !allowed {
		return
	}
	if r.Method == http.MethodGet {
		states, err := app.workspacePlugins.List(r.Context(), scope)
		if err != nil {
			workspaceError(w, err)
			return
		}
		for _, state := range states {
			if state.AppID == workspacePluginID {
				reply(w, http.StatusOK, state)
				return
			}
		}
		workspaceError(w, apps.ErrPluginUnavailable)
		return
	}
	var body struct {
		Active *bool `json:"active"`
	}
	if !decode(w, r, &body) {
		return
	}
	if body.Active == nil {
		writeError(w, http.StatusBadRequest, "Choose whether the plugin is active.")
		return
	}
	state, err := app.workspacePlugins.SetActive(r.Context(), workspacePluginID, scope, actor.ID, *body.Active)
	if err != nil {
		workspaceError(w, err)
		return
	}
	reply(w, http.StatusOK, state)
}

// workspaceMemo admits only the workspace owner and an effective scoped switch.
func (app *HTTP) workspaceMemo(w http.ResponseWriter, r *http.Request, actor auth.User) {
	id := r.PathValue("organization")
	if err := app.admitWorkspaceMemo(r.Context(), id, actor.ID); err != nil {
		workspaceRouteError(w, err)
		return
	}
	var body map[string]any
	if r.Method == http.MethodPut {
		var input struct {
			Text *string `json:"text"`
		}
		if !decode(w, r, &input) {
			return
		}
		if input.Text != nil {
			body = map[string]any{"text": *input.Text}
		}
	}
	result, err := app.workspaceMemoValue(r.Context(), id, actor.ID, r.Method, body)
	if err != nil {
		workspaceRouteError(w, err)
		return
	}
	reply(w, http.StatusOK, result)
}

// workspaceError exposes stable HTTP failures while protecting database diagnostics.
func workspaceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, apps.ErrPluginUnavailable), errors.Is(err, sql.ErrNoRows):
		writeError(w, http.StatusNotFound, "Workspace Notes is unavailable.")
	case errors.Is(err, apps.ErrPluginScope):
		writeError(w, http.StatusBadRequest, "Invalid workspace scope.")
	case errors.Is(err, apps.ErrPluginDependency):
		writeError(w, http.StatusConflict, "A workspace feature dependency prevents the switch.")
	default:
		report(w, err)
	}
}
