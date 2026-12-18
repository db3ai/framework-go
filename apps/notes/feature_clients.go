package notes

import (
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/browser"
	"github.com/db3ai/framework-go/auth"
)

const workspaceClientAssets = "/assets/workspace-app-clients/"

// WithBrowserClients binds Notes to the admitted runtime used by its browser and queue roles.
func (app *HTTP) WithBrowserClients(runtime *apps.Runtime) *HTTP {
	configured := *app
	configured.runtime = runtime
	return &configured
}

// mountBrowserClients serves the admitted manifest and exact resource routes to signed-in viewers.
func (app *HTTP) mountBrowserClients(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/apps", app.requireUser(app.listApps))
	global := []browser.Published{}
	if app.runtime != nil {
		global = app.runtime.BrowserClients()
	}
	mux.HandleFunc("GET /api/app-clients", app.requireUser(func(w http.ResponseWriter, _ *http.Request, _ auth.User) {
		writeClientCatalogue(w, global)
	}))
	mux.HandleFunc("GET /api/app-navigation", app.requireUser(func(w http.ResponseWriter, request *http.Request, actor auth.User) {
		if app.runtime == nil {
			writeClientNavigation(w, apps.NavigationResult{Apps: []apps.AppNavigation{}, Unavailable: []string{}}, nil)
			return
		}
		result, err := app.runtime.Navigation(request.Context(), actor.ID)
		writeClientNavigation(w, result, err)
	}))
	for _, client := range global {
		for _, asset := range client.Assets() {
			mux.HandleFunc("GET "+asset.Path, app.requireUser(func(w http.ResponseWriter, request *http.Request, _ auth.User) {
				serveClientAsset(w, request, asset)
			}))
		}
	}
	if app.runtime != nil && app.workspacePlugins != nil {
		app.mountWorkspaceClients(mux, global)
	}
}

// mountWorkspaceClients projects the workspace's switches into navigation and checks them again for every asset.
func (app *HTTP) mountWorkspaceClients(mux *http.ServeMux, global []browser.Published) {
	mux.HandleFunc("GET /api/note-workspaces/{organization}/app-navigation", app.requireWorkspaceClient(
		func(w http.ResponseWriter, request *http.Request, actor auth.User, scope apps.PluginScope) {
			result, err := app.workspacePlugins.Navigation(request.Context(), actor.ID, scope)
			writeClientNavigation(w, result, err)
		},
	))
	mux.HandleFunc("GET /api/note-workspaces/{organization}/app-clients", app.requireWorkspaceClient(
		func(w http.ResponseWriter, request *http.Request, _ auth.User, scope apps.PluginScope) {
			states, err := app.workspacePlugins.List(request.Context(), scope)
			if err != nil {
				report(w, err)
				return
			}
			active := make(map[string]bool, len(states))
			for _, state := range states {
				active[state.AppID] = state.Active
			}
			visible := append([]browser.Published{}, global...)
			for _, client := range app.runtime.ScopedBrowserClients(workspaceClientAssets + scope.ID + "/") {
				if active[client.ID] {
					visible = append(visible, client)
				}
			}
			writeClientCatalogue(w, visible)
		},
	))
	for _, client := range app.runtime.ScopedBrowserClients(workspaceClientAssets + "{organization}/") {
		for _, asset := range client.Assets() {
			mux.HandleFunc("GET "+asset.Path, app.requireWorkspaceClient(func(w http.ResponseWriter, request *http.Request, _ auth.User, scope apps.PluginScope) {
				active, err := app.workspacePlugins.IsActive(request.Context(), client.ID, scope)
				if err != nil {
					report(w, err)
					return
				}
				if !active {
					writeError(w, http.StatusNotFound, "App is unavailable in this workspace.")
					return
				}
				serveClientAsset(w, request, asset)
			}))
		}
	}
}

// requireWorkspaceClient checks the current session and workspace ownership before reading feature state.
func (app *HTTP) requireWorkspaceClient(handler func(http.ResponseWriter, *http.Request, auth.User, apps.PluginScope)) http.HandlerFunc {
	return app.requireUser(func(w http.ResponseWriter, request *http.Request, actor auth.User) {
		w.Header().Set("Cache-Control", "private, no-store")
		if scope, allowed := app.ownedWorkspace(w, request, actor); allowed {
			handler(w, request, actor, scope)
		}
	})
}

// writeClientCatalogue sends compiled manifests only for the authorized view.
func writeClientCatalogue(w http.ResponseWriter, clients []browser.Published) {
	w.Header().Set("Cache-Control", "private, no-store")
	reply(w, http.StatusOK, map[string]any{"apps": clients})
}

// writeClientNavigation keeps viewer-specific data out of shared caches.
func writeClientNavigation(w http.ResponseWriter, result apps.NavigationResult, err error) {
	w.Header().Set("Cache-Control", "private, no-store")
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, result)
}

// serveClientAsset returns the exact linked bytes after the route's authorization succeeds.
func serveClientAsset(w http.ResponseWriter, request *http.Request, asset browser.Asset) {
	w.Header().Set("Content-Type", asset.ContentType)
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
	http.ServeContent(w, request, path.Base(asset.Path), time.Time{}, strings.NewReader(asset.Body))
}
