package notes

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"strings"
	"unicode/utf16"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/storage"
)

const (
	workspaceDiskFilePath   = "/workspaces/:organization/storage/file"
	workspaceDiskImportPath = "/workspaces/:organization/storage/import"
)

// workspaceDiskRoute describes the private disk writer and its corresponding read.
func workspaceDiskRoute(method, path string) apps.RouteContract {
	entry := workspaceUploadRoute()
	entry.Path = path
	entry.Method = method
	entry.Input.Query = map[string]any{
		"type": "object",
		"properties": map[string]any{
			"disk": map[string]any{"type": "string"},
			"path": map[string]any{"type": "string"},
		},
	}
	if method == http.MethodGet {
		entry.SecretInput = false
		entry.Summary = "Read a file from the workspace disk."
		entry.Risk, entry.Status, entry.Upload, entry.Download = apps.RoutePrivate, http.StatusOK, nil, true
		return entry
	}
	var upload *apps.RouteUpload
	var err error
	if path == workspaceDiskImportPath {
		entry.Summary = "Import a text or PDF file to the workspace disk."
		upload, err = apps.NewStreamRouteUpload(64*1024, media.UploadText, media.UploadPDF)
		if err == nil {
			upload, err = upload.WithTypeLimits(map[media.UploadKind]int64{media.UploadPDF: 128 * 1024})
		}
	} else {
		entry.Summary = "Write a file to the workspace disk."
		upload, err = apps.NewStreamRouteUpload(workspaceUploadBytes)
	}
	if err != nil {
		panic(err)
	}
	entry.Upload = upload
	return entry
}

// isWorkspaceDiskRoute identifies the app-owned disk routes in the workspace mount.
func isWorkspaceDiskRoute(entry apps.RouteContract) bool {
	return entry.Path == workspaceDiskFilePath || entry.Path == workspaceDiskImportPath
}

// describedWorkspaceDiskFile keeps workspace admission in front of both raw and resumable disk writes.
func (app *HTTP) describedWorkspaceDiskFile(writer http.ResponseWriter, request *http.Request, actor auth.User, route apps.RouteContract) {
	ctx := request.Context()
	workspace := request.PathValue("organization")
	if err := app.admitWorkspaceMemo(ctx, workspace, actor.ID); err != nil {
		workspaceRouteError(writer, err)
		return
	}
	caller := apps.RouteCaller{Actor: apps.RouteActor{ID: actor.ID}, Params: map[string]string{"organization": workspace}}
	stream := apps.StreamUpload{Accept: app.acceptWorkspaceDiskFile, Write: app.writeWorkspaceDiskFile}
	var err error
	switch {
	case route.Download:
		err = app.readWorkspaceDiskFile(writer, request, route, caller)
	case apps.IsResumableRouteUpload(request):
		err = apps.ServeResumableStreamRouteUpload(writer, request, route, caller, app.resumableUploads, request.PathValue("upload"), stream)
	case request.Method == http.MethodPost:
		err = apps.ServeStreamRouteUpload(writer, request, route, caller, stream)
	default:
		http.NotFound(writer, request)
	}
	if err != nil {
		workspaceRouteError(writer, err)
	}
}

// acceptWorkspaceDiskFile checks the named disk and destination before any upload bytes are accepted.
func (app *HTTP) acceptWorkspaceDiskFile(_ context.Context, caller apps.RouteCaller, input apps.RouteArguments, name string) error {
	_, _, _, _, err := app.workspaceDiskTarget(caller, input, name)
	return err
}

// writeWorkspaceDiskFile uses the configured provider to publish the file in the app-owned workspace prefix.
func (app *HTTP) writeWorkspaceDiskFile(ctx context.Context, caller apps.RouteCaller, input apps.RouteArguments, name string, body io.Reader) (any, error) {
	disk, diskName, key, path, err := app.workspaceDiskTarget(caller, input, name)
	if err != nil {
		return nil, err
	}
	if _, err := disk.Write(ctx, key, body); err != nil {
		return nil, err
	}
	return map[string]string{"disk": diskName, "path": path}, nil
}

// readWorkspaceDiskFile streams one admitted file through the same disk and path policy.
func (app *HTTP) readWorkspaceDiskFile(writer http.ResponseWriter, request *http.Request, route apps.RouteContract, caller apps.RouteCaller) error {
	call, err := apps.ReadRouteRequest(writer, request, caller, apps.RouteRequestOptions{})
	if err != nil {
		return err
	}
	input, err := route.Input.Parse(call)
	if err != nil {
		return err
	}
	disk, _, key, _, err := app.workspaceDiskTarget(caller, input, "")
	if err != nil {
		return err
	}
	file, err := disk.Read(request.Context(), key)
	if errors.Is(err, fs.ErrNotExist) {
		return &apps.RouteFailure{Status: http.StatusNotFound, Message: "That file is unavailable."}
	}
	if err != nil {
		return err
	}
	defer file.Close()
	writer.Header().Set("Content-Type", "application/octet-stream")
	writer.Header().Set("Cache-Control", "private, no-store")
	_, _ = io.Copy(writer, file)
	return nil
}

// workspaceDiskTarget confines normalized paths to the admitted workspace's own prefix.
func (app *HTTP) workspaceDiskTarget(caller apps.RouteCaller, input apps.RouteArguments, filename string) (storage.Disk, string, string, string, error) {
	missing := &apps.RouteFailure{Status: http.StatusNotFound, Message: "That storage disk is unavailable."}
	if app.attachmentDisks == nil {
		return nil, "", "", "", missing
	}
	query, _ := input.Query.Value.(map[string]any)
	name := app.attachmentDisks.DefaultName()
	if value, found := query["disk"]; found {
		name, _ = value.(string)
		if name == "" {
			return nil, "", "", "", missing
		}
	}
	disk, err := app.attachmentDisks.Disk(name)
	if errors.Is(err, storage.ErrUnknownDisk) {
		return nil, "", "", "", missing
	}
	if err != nil {
		return nil, "", "", "", err
	}
	target := any(filename)
	if value, found := query["path"]; found {
		target = value
	}
	path, err := workspaceDiskPath(target)
	if err != nil {
		return nil, "", "", "", err
	}
	key := "workspace-disk/" + caller.Params["organization"] + path
	return disk, name, key, path, nil
}

// workspaceDiskPath accepts the same slash-separated file paths as the Cloud storage form.
func workspaceDiskPath(value any) (string, error) {
	invalid := &apps.RouteFailure{Status: http.StatusBadRequest, Message: "That path is not valid."}
	text, ok := value.(string)
	if !ok || len(utf16.Encode([]rune(text))) > 1024 || strings.ContainsAny(text, "\x00\\") {
		return "", invalid
	}
	parts := make([]string, 0)
	for part := range strings.SplitSeq(text, "/") {
		if part == "" {
			continue
		}
		if part == "." || part == ".." || len(utf16.Encode([]rune(part))) > 255 {
			return "", invalid
		}
		parts = append(parts, part)
	}
	if len(parts) == 0 {
		return "", &apps.RouteFailure{Status: http.StatusBadRequest, Message: "Choose a file or folder."}
	}
	key, err := storage.NormalizePath(strings.Join(parts, "/"), false)
	if err != nil {
		return "", invalid
	}
	return "/" + key, nil
}
