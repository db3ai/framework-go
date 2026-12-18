package apps

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"unicode/utf8"

	"github.com/db3ai/framework-go/media"
)

// ReceiveRouteUpload checks the admitted request and stores its stream in the authorized library.
// The action receives a committed file only after validation and storage both succeed.
func ReceiveRouteUpload(
	request *http.Request, route RouteContract, caller RouteCaller, manager *media.Manager, authorize RouteLibrary,
) (media.VersionedItem, error) {
	if route.Upload == nil || route.Upload.stream {
		return media.VersionedItem{}, errors.New("route has no upload policy")
	}
	args, err := uploadRouteInputs(request, route, caller)
	if err != nil {
		return media.VersionedItem{}, err
	}
	if err := checkUploadMediaType(request); err != nil {
		return media.VersionedItem{}, err
	}
	library, err := authorize(request.Context(), caller, args)
	if err != nil {
		return media.VersionedItem{}, err
	}
	name, err := rawUploadName(request)
	if err != nil {
		return media.VersionedItem{}, err
	}
	uploaded, err := manager.StoreUpload(request.Context(), library, request.Body, media.UploadOptions{
		Name: name, Kinds: route.Upload.kinds, FolderPath: route.Upload.folderPath, MaxBytes: route.Upload.byteLimit(name),
	})
	var refusal *media.UploadRefusal
	if errors.As(err, &refusal) {
		return media.VersionedItem{}, &RouteFailure{Status: http.StatusBadRequest, Message: refusal.Message}
	}
	return uploaded, err
}

// StreamUpload handles app-owned storage. Accept runs before any bytes are read.
// Write must consume the stream through EOF before publishing its result.
type StreamUpload struct {
	Accept func(context.Context, RouteCaller, RouteArguments, string) error
	Write  func(context.Context, RouteCaller, RouteArguments, string, io.Reader) (any, error)
}

// ServeStreamRouteUpload enforces the declared policy and gives the admitted raw body to the app.
func ServeStreamRouteUpload(writer http.ResponseWriter, request *http.Request, route RouteContract, caller RouteCaller, stream StreamUpload) error {
	policy := route.Upload
	if policy == nil || !policy.stream || stream.Write == nil {
		return errors.New("route has no stream upload writer")
	}
	args, err := uploadRouteInputs(request, route, caller)
	if err != nil {
		return err
	}
	if err := checkUploadMediaType(request); err != nil {
		return err
	}
	name, err := rawUploadName(request)
	if err != nil {
		return err
	}
	if err := checkStreamUploadName(policy, name); err != nil {
		return err
	}
	ctx := request.Context()
	if stream.Accept != nil {
		if err := stream.Accept(ctx, caller, args, name); err != nil {
			return err
		}
	}
	limit := policy.byteLimit(name)
	if request.ContentLength > limit {
		return streamUploadTooLarge(name, limit)
	}
	result, err := stream.Write(ctx, caller, args, name, http.MaxBytesReader(writer, request.Body, limit))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return streamUploadTooLarge(name, limit)
	}
	if err != nil {
		return err
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return sendUploadJSON(writer, uploadStatus(route), data)
}

// uploadRouteInputs validates path and query data while leaving the stream unread.
func uploadRouteInputs(request *http.Request, route RouteContract, caller RouteCaller) (RouteArguments, error) {
	call, err := routeRequestInputs(request, caller)
	if err != nil {
		return RouteArguments{}, err
	}
	return parseRouteMediaInputs(route, call)
}

// checkUploadMediaType requires the raw upload representation.
func checkUploadMediaType(request *http.Request) error {
	contentType, _, _ := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if contentType != "application/octet-stream" {
		return &RouteFailure{Status: http.StatusBadRequest, Message: "Send the file as application/octet-stream."}
	}
	return nil
}

// rawUploadName decodes a URI component without changing literal plus characters.
func rawUploadName(request *http.Request) (string, error) {
	name, err := url.PathUnescape(request.Header.Get("X-File-Name"))
	if err != nil || name == "" || !utf8.ValidString(name) {
		return "", &RouteFailure{Status: http.StatusBadRequest, Message: "Send the file name in x-file-name."}
	}
	return name, nil
}

// checkStreamUploadName applies a custom writer's optional filename allowlist.
func checkStreamUploadName(policy *RouteUpload, name string) error {
	if len(policy.kinds) == 0 {
		return nil
	}
	_, err := media.UploadKindForName(name, policy.kinds)
	return resumableFailure(err)
}

// streamUploadTooLarge reports the byte limit without exposing the target storage path.
func streamUploadTooLarge(name string, limit int64) error {
	return &RouteFailure{Status: http.StatusBadRequest, Message: fmt.Sprintf("%s is larger than %d bytes.", name, limit)}
}
