package notes

import (
	"context"
	"net/http"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/media"
)

const workspaceUploadBytes = 1 << 20

// WithResumableUploads shares the process-owned staging directory across web generations.
func (app *HTTP) WithResumableUploads(store *media.ResumableUploads) *HTTP {
	configured := *app
	configured.resumableUploads = store
	return &configured
}

// workspaceUploadRoute exposes a bounded upload in the workspace's private media library.
func workspaceUploadRoute() apps.RouteContract {
	upload, err := apps.NewRouteUpload([]media.UploadKind{media.UploadMarkdown, media.UploadText, media.UploadPDF, media.UploadPNG}, workspaceUploadBytes, "/imports")
	if err != nil {
		panic(err)
	}
	return apps.RouteContract{
		AppID: workspacePluginID,
		RouteDescription: apps.RouteDescription{
			Method: http.MethodPost, Path: "/workspaces/:organization/files",
		},
		Summary: "Upload a private workspace file.", Risk: apps.RouteChange, Status: http.StatusCreated, Upload: upload, SecretInput: true,
		Input: apps.RouteInput{Params: map[string]any{
			"type": "object", "required": []string{"organization"},
			"properties": map[string]any{"organization": map[string]any{"type": "string"}},
		}},
	}
}

// describedWorkspaceUpload checks the app and workspace before consuming the binary stream.
func (app *HTTP) describedWorkspaceUpload(writer http.ResponseWriter, request *http.Request, actor auth.User, route apps.RouteContract) {
	workspace := request.PathValue("organization")
	if err := app.admitWorkspaceAction(request.Context(), workspace); err != nil {
		workspaceRouteError(writer, err)
		return
	}
	caller := apps.RouteCaller{Actor: apps.RouteActor{ID: actor.ID}, Params: map[string]string{"organization": workspace}}
	if apps.IsResumableRouteUpload(request) {
		if err := apps.ServeResumableRouteUpload(writer, request, route, caller, app.media, app.resumableUploads,
			request.PathValue("file"), app.workspaceUploadLibrary, workspaceUploadReceipt); err != nil {
			workspaceRouteError(writer, err)
		}
		return
	}
	if request.Method != http.MethodPost {
		http.NotFound(writer, request)
		return
	}
	item, err := apps.ReceiveRouteUpload(request, route, caller, app.media, app.workspaceUploadLibrary)
	if err != nil {
		workspaceRouteError(writer, err)
		return
	}
	reply(writer, route.Status, workspaceUploadReceipt(item))
}

// workspaceUploadReceipt supplies the same public file fields for a raw upload or a resumable receipt.
func workspaceUploadReceipt(item media.VersionedItem) any {
	return map[string]any{"file": map[string]any{
		"id": item.ID, "version": item.File.ID, "name": item.File.Name, "path": item.Path,
		"mimeType": item.File.MIMEType, "size": item.File.Size,
	}}
}

// workspaceUploadLibrary resolves or creates the editor's library only for its current owner.
func (app *HTTP) workspaceUploadLibrary(ctx context.Context, caller apps.RouteCaller, args apps.RouteArguments) (media.Library, error) {
	workspace, err := app.workspaceMediaOwner(ctx, caller, args)
	if err != nil {
		return media.Library{}, err
	}
	return app.media.LibraryFor(ctx, workspaceFileScope, workspace, workspaceFileKey)
}
