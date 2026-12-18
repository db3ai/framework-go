package apps

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/media"
)

const routeDocumentPolicy = "sandbox allow-scripts allow-forms allow-popups allow-modals; default-src 'none'; script-src 'unsafe-inline' https:; style-src 'unsafe-inline' https:; img-src data: blob: https:; font-src data: https:; media-src data: blob: https:; form-action 'none'; frame-ancestors 'self'"

// RouteLibrary resolves one media library from the verified user and parsed inputs.
// The application owns authorization for the library.
type RouteLibrary func(context.Context, RouteCaller, RouteArguments) (media.Library, error)

// ServeRouteDownload serves one admitted route's private stream or public version metadata.
// Errors before the response starts are returned to the host for its normal error handling.
func ServeRouteDownload(
	writer http.ResponseWriter, request *http.Request, route RouteContract, caller RouteCaller,
	manager *media.Manager, authorize RouteLibrary,
) error {
	call, err := routeRequestInputs(request, caller)
	if err != nil {
		return err
	}
	args, err := parseRouteMediaInputs(route, call)
	if err != nil {
		return err
	}
	params, _ := args.Params.Value.(map[string]any)
	id, _ := params["file"].(string)
	if !routeFileID(id) {
		return &RouteFailure{Status: http.StatusBadRequest, Message: "Name the file by its id."}
	}
	library, err := authorize(request.Context(), caller, args)
	if err != nil {
		return err
	}
	download, err := manager.ResolveDownload(request.Context(), library, id)
	if err != nil {
		return routeDownloadError(err)
	}
	query, _ := args.Query.Value.(map[string]any)
	if _, metadata := query["about"]; metadata {
		return writeRouteDownloadInfo(writer, request.Context(), manager, library, download)
	}
	file, stream, err := manager.Open(request.Context(), library, download.File.ID)
	if err != nil {
		return routeDownloadError(err)
	}
	defer stream.Close()
	_, attachment := query["download"]
	writeRouteFileHeaders(writer.Header(), file, download.Pinned, attachment)
	writer.WriteHeader(http.StatusOK)
	_, _ = io.Copy(writer, stream)
	return nil
}

// writeRouteDownloadInfo projects the selected version and history without opening storage.
func writeRouteDownloadInfo(writer http.ResponseWriter, ctx context.Context, manager *media.Manager, library media.Library, download media.Download) error {
	versions, err := manager.DownloadVersions(ctx, library, download)
	if err != nil {
		return routeDownloadError(err)
	}
	file := download.File
	id := download.ItemID
	if id == "" {
		id = file.ID
	}
	payload, err := json.Marshal(map[string]any{
		"id": id, "name": file.Name, "mimeType": file.MIMEType,
		"size": file.Size, "version": file.ID, "versions": versions,
	})
	if err != nil {
		return err
	}
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(payload)
	return nil
}

// writeRouteFileHeaders keeps file content isolated and caches only immutable references.
func writeRouteFileHeaders(headers http.Header, file media.File, pinned, attachment bool) {
	mimeType := file.MIMEType
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	contentType := mimeType
	if strings.HasPrefix(mimeType, "text/") || mimeType == "image/svg+xml" || mimeType == "application/json" {
		contentType += "; charset=utf-8"
	}
	mode := "inline"
	if attachment {
		mode = "attachment"
	}
	policy := "default-src 'none'; frame-ancestors 'self'; sandbox"
	if mimeType == "text/html" || mimeType == "image/svg+xml" {
		policy = routeDocumentPolicy
	}
	cache := "private, no-cache"
	if pinned {
		cache = "private, max-age=31536000, immutable"
	}
	name := file.Name
	if name == "" {
		name = "file"
	}
	headers.Set("Content-Type", contentType)
	headers.Set("Content-Disposition", mode+"; filename*=UTF-8''"+routeFileName(name))
	headers.Set("X-Content-Type-Options", "nosniff")
	headers.Set("X-Frame-Options", "SAMEORIGIN")
	headers.Set("Content-Security-Policy", policy)
	headers.Set("Cross-Origin-Resource-Policy", "same-origin")
	headers.Set("Cache-Control", cache)
	if file.Size > 0 {
		headers.Set("Content-Length", strconv.FormatInt(file.Size, 10))
	}
}

// routeFileName encodes the filename component using the shared UTF-8 wire convention.
func routeFileName(name string) string {
	const hexadecimal = "0123456789ABCDEF"
	var result strings.Builder
	for index := range len(name) {
		character := name[index]
		if (character >= 'A' && character <= 'Z') || (character >= 'a' && character <= 'z') ||
			(character >= '0' && character <= '9') || strings.IndexByte("-_.!~*'()", character) >= 0 {
			result.WriteByte(character)
		} else {
			result.WriteByte('%')
			result.WriteByte(hexadecimal[character>>4])
			result.WriteByte(hexadecimal[character&15])
		}
	}
	return result.String()
}

// routeFileID checks the file parameter syntax before selecting the caller's library.
func routeFileID(id string) bool {
	if len(id) != 26 {
		return false
	}
	for index := range len(id) {
		character := id[index]
		if !(character >= 'A' && character <= 'Z') && !(character >= '0' && character <= '9') {
			return false
		}
	}
	return true
}

// routeDownloadError makes missing scoped references public without exposing storage diagnostics.
func routeDownloadError(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return &RouteFailure{Status: http.StatusNotFound, Message: "That file is no longer available."}
	}
	return err
}
