package notes

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"unicode"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
)

const workspaceMCPPath = "/api/note-workspaces/mcp"

// workspaceMemoRoutes describes the same scoped memo endpoints that are mounted below.
func workspaceMemoRoutes() []apps.RouteContract {
	const path = "/workspaces/:organization/memo"
	scope := map[string]any{
		"type": "object", "required": []string{"organization"},
		"properties": map[string]any{"organization": map[string]any{"type": "string"}},
	}
	query := map[string]any{
		"type": "object", "properties": map[string]any{
			"limit": map[string]any{"type": "string", "pattern": memoLinePattern},
			"start": map[string]any{"type": "string", "pattern": memoLinePattern},
		},
	}
	body := map[string]any{
		"type": "object", "additionalProperties": false, "required": []string{"text"},
		"properties": map[string]any{"text": map[string]any{"type": "string", "maxLength": 4096, "description": "At most 4096 UTF-8 bytes."}},
	}
	input := (apps.RouteInput{}).WithParams(scope, parseMemoScope)
	return []apps.RouteContract{
		{AppID: workspacePluginID, RouteDescription: apps.RouteDescription{Method: http.MethodGet, Path: path},
			Summary: "Read the workspace memo.", Risk: apps.RoutePrivate, Input: input.WithQuery(query, parseMemoWindow)},
		{AppID: workspacePluginID, RouteDescription: apps.RouteDescription{Method: http.MethodPut, Path: path},
			Summary: "Replace the workspace memo.", Risk: apps.RouteChange, Input: input.WithBody(body, parseMemoBody), SecretInput: true},
	}
}

// workspaceRouteContracts lists the feature's HTTP actions for its mount and API reference.
func workspaceRouteContracts() []apps.RouteContract {
	return append(workspaceMemoRoutes(), workspaceUploadRoute(), workspaceDownloadRoute(),
		workspaceDiskRoute(http.MethodPost, workspaceDiskFilePath), workspaceDiskRoute(http.MethodGet, workspaceDiskFilePath),
		workspaceDiskRoute(http.MethodPost, workspaceDiskImportPath))
}

// selectWorkspaceMemoTools binds workspace identity outside the model's arguments.
func selectWorkspaceMemoTools(entries []apps.RouteContract) ([]apps.RouteTool, error) {
	return apps.RouteTools(entries, apps.RouteToolOptions{
		Risks: []apps.RouteRisk{apps.RoutePrivate, apps.RouteChange}, Fixed: []string{"organization"},
	})
}

// mountWorkspaceRouteReference uses one route table for the HTTP mount and published reference.
func (app *HTTP) mountWorkspaceRouteReference(mux *http.ServeMux) {
	entries := workspaceRouteContracts()
	upload := workspaceUploadRoute()
	for _, route := range entries {
		handler := app.requireUser(
			func(writer http.ResponseWriter, request *http.Request, actor auth.User) {
				switch {
				case isWorkspaceDiskRoute(route):
					app.describedWorkspaceDiskFile(writer, request, actor, route)
				case route.Upload != nil:
					app.describedWorkspaceUpload(writer, request, actor, route)
				case route.Download && apps.IsResumableRouteUpload(request):
					app.describedWorkspaceUpload(writer, request, actor, upload)
				case route.Download:
					app.describedWorkspaceDownload(writer, request, actor, route)
				default:
					app.describedWorkspaceMemo(writer, request, actor, route)
				}
			},
		)
		mux.HandleFunc(route.Method+" "+apps.RoutePath(route, ""), route.WithInputPrivacy(handler))
	}
	if app.resumableUploads != nil {
		continuation := apps.RoutePath(upload, "") + "/{file}"
		resume := upload.WithInputPrivacy(app.requireUser(func(writer http.ResponseWriter, request *http.Request, actor auth.User) {
			app.describedWorkspaceUpload(writer, request, actor, upload)
		}))
		mux.HandleFunc("PATCH "+continuation, resume)
		mux.HandleFunc("DELETE "+continuation, resume)
		for _, diskUpload := range entries {
			if diskUpload.Upload == nil || !isWorkspaceDiskRoute(diskUpload) {
				continue
			}
			diskAddress := apps.RoutePath(diskUpload, "") + "/{upload}"
			resumeDisk := diskUpload.WithInputPrivacy(app.requireUser(func(writer http.ResponseWriter, request *http.Request, actor auth.User) {
				app.describedWorkspaceDiskFile(writer, request, actor, diskUpload)
			}))
			for _, method := range []string{http.MethodHead, http.MethodPatch, http.MethodDelete} {
				mux.HandleFunc(method+" "+diskAddress, resumeDisk)
			}
		}
	}
	workspace := os.Getenv("DB3_NOTES_MCP_WORKSPACE")
	var tools []apps.RouteTool
	if db.ValidID(workspace) {
		var err error
		tools, err = selectWorkspaceMemoTools(entries)
		if err != nil {
			panic(err)
		}
		mcp := apps.RouteMCP(apps.RouteMCPOptions{
			Origin: app.origin, Tools: tools, ServerInfo: map[string]string{"name": "notes-workspace", "title": "Notes Workspace", "version": "1"},
			Authorize: func(request *http.Request) (apps.RouteCaller, error) {
				return app.authorizeWorkspaceTool(request, workspace)
			},
			Invoke: app.invokeWorkspaceTool,
		})
		mux.Handle("POST "+workspaceMCPPath, mcp)
		mux.Handle("GET "+workspaceMCPPath, mcp)
	}
	spec := apps.RouteOpenAPI(entries, apps.OpenAPIOptions{Info: apps.OpenAPIInfo{Title: "Notes Workspace API", Version: "1"}, Tools: tools})
	markdown := apps.RouteReference(spec, "", "")
	mux.HandleFunc("GET /api/note-workspaces/openapi.json", func(writer http.ResponseWriter, _ *http.Request) {
		reply(writer, http.StatusOK, spec)
	})
	mux.HandleFunc("GET /api/note-workspaces/reference.md", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		_, _ = writer.Write([]byte(markdown))
	})
}

// describedWorkspaceMemo admits the feature and passes the HTTP inputs to the shared action.
func (app *HTTP) describedWorkspaceMemo(writer http.ResponseWriter, request *http.Request, actor auth.User, route apps.RouteContract) {
	caller := apps.RouteCaller{Actor: apps.RouteActor{ID: actor.ID}, Params: map[string]string{"organization": request.PathValue("organization")}}
	if err := app.admitWorkspaceAction(request.Context(), caller.Params["organization"]); err != nil {
		workspaceRouteError(writer, err)
		return
	}
	call, err := apps.ReadRouteRequest(writer, request, caller, apps.RouteRequestOptions{RequireJSON: route.Method == http.MethodPut})
	if err != nil {
		workspaceRouteError(writer, err)
		return
	}
	result, err := app.executeWorkspaceRoute(request.Context(), route, call)
	if err != nil {
		workspaceRouteError(writer, err)
		return
	}
	reply(writer, http.StatusOK, result)
}

// authorizeWorkspaceTool resolves a bearer session and fixes its tool scope.
func (app *HTTP) authorizeWorkspaceTool(request *http.Request, workspace string) (apps.RouteCaller, error) {
	rejected := &apps.RouteFailure{Status: http.StatusUnauthorized, Message: "Please sign in."}
	header := strings.Fields(request.Header.Get("Authorization"))
	if len(header) != 2 || !strings.EqualFold(header[0], "Bearer") {
		return apps.RouteCaller{}, rejected
	}
	session, err := app.users.AuthenticateSession(browserSessionContext(request), header[1])
	if errors.Is(err, auth.ErrSession) {
		return apps.RouteCaller{}, rejected
	}
	if err != nil {
		return apps.RouteCaller{}, err
	}
	owned, err := app.workspaceOwned(request.Context(), workspace, session.User.ID)
	if err != nil {
		return apps.RouteCaller{}, err
	}
	if !owned {
		return apps.RouteCaller{}, &apps.RouteFailure{Status: http.StatusForbidden, Message: "Workspace access is required."}
	}
	return apps.RouteCaller{Actor: apps.RouteActor{ID: session.User.ID}, Params: map[string]string{"organization": workspace}}, nil
}

// invokeWorkspaceTool shares the same activation, input and persistence path as the HTTP action.
func (app *HTTP) invokeWorkspaceTool(ctx context.Context, route apps.RouteContract, call apps.RouteCall) (any, error) {
	if err := app.admitWorkspaceAction(ctx, call.Params["organization"]); err != nil {
		return nil, err
	}
	return app.executeWorkspaceRoute(ctx, route, call)
}

// admitWorkspaceAction applies the described route's availability gate before decoding its inputs.
func (app *HTTP) admitWorkspaceAction(ctx context.Context, id string) error {
	err := app.requireWorkspacePlugin(ctx, id)
	if errors.Is(err, apps.ErrPluginUnavailable) {
		return &apps.RouteFailure{Status: http.StatusNotFound, Message: "App is unavailable."}
	}
	return err
}

// executeWorkspaceRoute parses once for every transport before checking ownership and accessing the memo.
func (app *HTTP) executeWorkspaceRoute(ctx context.Context, route apps.RouteContract, call apps.RouteCall) (map[string]string, error) {
	input, err := route.Input.Parse(call)
	if err != nil {
		return nil, err
	}
	id := input.Params.Value.(map[string]any)["organization"].(string)
	if err := app.requireMemoOwner(ctx, id, call.Actor.ID); err != nil {
		return nil, err
	}
	body, _ := input.Body.Value.(map[string]any)
	result, err := app.workspaceMemoValue(ctx, id, call.Actor.ID, route.Method, body)
	if err == nil && route.Method == http.MethodGet {
		result["text"] = readMemoWindow(result["text"], input.Query.Value.(map[string]any))
	}
	return result, err
}

// admitWorkspaceMemo validates current ownership before revealing plugin state.
func (app *HTTP) admitWorkspaceMemo(ctx context.Context, id, actor string) error {
	if err := app.requireMemoOwner(ctx, id, actor); err != nil {
		return err
	}
	return app.requireWorkspacePlugin(ctx, id)
}

// requireMemoOwner validates a memo workspace against the session actor.
func (app *HTTP) requireMemoOwner(ctx context.Context, id, actor string) error {
	missing := &apps.RouteFailure{Status: http.StatusNotFound, Message: "Workspace not found."}
	if !db.ValidID(id) {
		return missing
	}
	owned, err := app.workspaceOwned(ctx, id, actor)
	if err != nil {
		return err
	}
	if !owned {
		return missing
	}
	return nil
}

// requireWorkspacePlugin reads the effective activation of the workspace feature.
func (app *HTTP) requireWorkspacePlugin(ctx context.Context, id string) error {
	if !db.ValidID(id) {
		return apps.ErrPluginUnavailable
	}
	active, err := app.workspacePlugins.Allows(ctx, workspacePluginID, map[string]string{"organization": id})
	if err != nil && !errors.Is(err, apps.ErrPluginUnavailable) {
		return err
	}
	if !active || errors.Is(err, apps.ErrPluginUnavailable) {
		return apps.ErrPluginUnavailable
	}
	return nil
}

// workspaceMemoValue validates and reads or saves the same private record for every transport.
func (app *HTTP) workspaceMemoValue(ctx context.Context, id, actor, method string, input map[string]any) (map[string]string, error) {
	var text string
	var err error
	if method == http.MethodGet {
		err = app.pool.QueryRowContext(ctx, "SELECT memo FROM notes_workspaces WHERE id=? AND owner=?", id, actor).Scan(&text)
	} else {
		value, ok := input["text"].(string)
		if !ok || len(input) != 1 || len(value) > 4096 {
			return nil, &apps.RouteFailure{Status: http.StatusBadRequest, Message: "Enter a memo up to 4096 bytes."}
		}
		text = value
		_, err = app.pool.ExecContext(ctx, "UPDATE notes_workspaces SET memo=? WHERE id=? AND owner=?", normalizeWorkspaceMemo(text), id, actor)
	}
	return map[string]string{"text": text}, err
}

// normalizeWorkspaceMemo applies the same boundary whitespace rule as the TypeScript memo field.
func normalizeWorkspaceMemo(text string) string {
	return strings.TrimFunc(text, func(character rune) bool {
		return character == '\uFEFF' || unicode.IsSpace(character) && character != '\u0085'
	})
}

// workspaceRouteError preserves public refusals and sends internal failures through the existing boundary.
func workspaceRouteError(writer http.ResponseWriter, err error) {
	var refusal *apps.RouteFailure
	if errors.As(err, &refusal) {
		writeError(writer, refusal.Status, refusal.Message)
		return
	}
	workspaceError(writer, err)
}
