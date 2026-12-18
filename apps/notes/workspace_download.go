package notes

import (
	"context"
	"database/sql"
	"errors"
	"net/http"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/media"
)

// workspaceDownloadRoute describes the same managed file stream the scoped Notes action serves.
func workspaceDownloadRoute() apps.RouteContract {
	return apps.RouteContract{
		AppID: workspacePluginID,
		RouteDescription: apps.RouteDescription{
			Method: http.MethodGet, Path: "/workspaces/:organization/files/:file",
		},
		Summary: "Read a private workspace file or its versions.", Risk: apps.RoutePrivate, Download: true,
		Input: apps.RouteInput{Params: map[string]any{
			"type": "object", "required": []string{"organization", "file"},
			"properties": map[string]any{
				"organization": map[string]any{"type": "string"},
				"file":         map[string]any{"type": "string"},
			},
		}},
	}
}

// describedWorkspaceDownload applies the scoped app gate before the reusable media adapter.
func (app *HTTP) describedWorkspaceDownload(writer http.ResponseWriter, request *http.Request, user auth.User, route apps.RouteContract) {
	workspace := request.PathValue("organization")
	if err := app.admitWorkspaceAction(request.Context(), workspace); err != nil {
		workspaceRouteError(writer, err)
		return
	}
	caller := apps.RouteCaller{
		Actor: apps.RouteActor{ID: user.ID},
		Params: map[string]string{
			"organization": workspace,
			"file":         request.PathValue("file"),
		},
	}
	if err := apps.ServeRouteDownload(writer, request, route, caller, app.media, app.workspaceDownloadLibrary); err != nil {
		workspaceRouteError(writer, err)
	}
}

// workspaceDownloadLibrary grants access to the current owner's existing workspace library.
func (app *HTTP) workspaceDownloadLibrary(ctx context.Context, caller apps.RouteCaller, args apps.RouteArguments) (media.Library, error) {
	workspace, err := app.workspaceMediaOwner(ctx, caller, args)
	if err != nil {
		return media.Library{}, err
	}
	library, err := app.media.FindLibrary(ctx, workspaceFileScope, workspace, workspaceFileKey)
	if errors.Is(err, sql.ErrNoRows) {
		return media.Library{}, &apps.RouteFailure{Status: http.StatusNotFound, Message: "That file is no longer available."}
	}
	return library, err
}

// workspaceMediaOwner checks the data owner and media configuration for described file routes.
func (app *HTTP) workspaceMediaOwner(ctx context.Context, caller apps.RouteCaller, args apps.RouteArguments) (string, error) {
	params, _ := args.Params.Value.(map[string]any)
	workspace, _ := params["organization"].(string)
	if err := app.requireMemoOwner(ctx, workspace, caller.Actor.ID); err != nil {
		return "", err
	}
	if app.media == nil {
		return "", &apps.RouteFailure{Status: http.StatusServiceUnavailable, Message: "File storage is unavailable."}
	}
	return workspace, nil
}
