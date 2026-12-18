package apps

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/db3ai/framework-go/media"
)

const (
	resumableVersion = "1.0.0"
	resumablePart    = "application/offset+octet-stream"
)

// IsResumableRouteUpload distinguishes tus requests from a route's JSON or raw uploads.
func IsResumableRouteUpload(request *http.Request) bool {
	if request.Header.Get("Tus-Resumable") == "" {
		return false
	}
	switch request.Method {
	case http.MethodPost:
		return request.Header.Get("Upload-Length") != ""
	case http.MethodHead, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}

// ServeResumableRouteUpload applies the route's input and library policy on each tus request.
// The host supplies a verified caller and an already admitted app and route.
func ServeResumableRouteUpload(writer http.ResponseWriter, request *http.Request, route RouteContract, caller RouteCaller,
	manager *media.Manager, store *media.ResumableUploads, id string, authorize RouteLibrary, describe func(media.VersionedItem) any) error {
	if route.Upload == nil || route.Upload.stream || manager == nil || store == nil {
		return &RouteFailure{Status: http.StatusServiceUnavailable, Message: "Resumable uploads are unavailable."}
	}
	args, err := uploadRouteInputs(request, route, caller)
	if err != nil {
		return err
	}
	library, err := authorize(request.Context(), caller, args)
	if err != nil {
		return err
	}
	return serveResumableUpload(writer, request, route, caller, store, id, nil, func(progress media.UploadProgress, input io.Reader) (any, error) {
		item, err := manager.StoreUpload(request.Context(), library, input, media.UploadOptions{
			Name: progress.Name, Kinds: route.Upload.kinds, FolderPath: route.Upload.folderPath,
			MaxBytes: route.Upload.byteLimit(progress.Name), Receipt: progress.ID,
		})
		if err != nil {
			return nil, err
		}
		return describe(item), nil
	})
}

// ServeResumableStreamRouteUpload gives the app a complete admitted stream once its last part arrives.
// The host supplies the authenticated caller after enforcing the app's route and feature guards.
func ServeResumableStreamRouteUpload(writer http.ResponseWriter, request *http.Request, route RouteContract, caller RouteCaller,
	store *media.ResumableUploads, id string, stream StreamUpload) error {
	policy := route.Upload
	if policy == nil || !policy.stream || store == nil || stream.Write == nil {
		return &RouteFailure{Status: http.StatusServiceUnavailable, Message: "Resumable uploads are unavailable."}
	}
	args, err := uploadRouteInputs(request, route, caller)
	if err != nil {
		return err
	}
	ctx := request.Context()
	accept := func(name string) error {
		if err := checkStreamUploadName(policy, name); err != nil {
			return err
		}
		if stream.Accept != nil {
			return stream.Accept(ctx, caller, args, name)
		}
		return nil
	}
	return serveResumableUpload(writer, request, route, caller, store, id, accept, func(progress media.UploadProgress, input io.Reader) (any, error) {
		if err := accept(progress.Name); err != nil {
			return nil, err
		}
		if limit := policy.byteLimit(progress.Name); progress.Length > limit {
			return nil, streamUploadTooLarge(progress.Name, limit)
		}
		return stream.Write(ctx, caller, args, progress.Name, input)
	})
}

// serveResumableUpload supplies one HTTP state machine for managed and app-owned uploads.
func serveResumableUpload(writer http.ResponseWriter, request *http.Request, route RouteContract, caller RouteCaller,
	store *media.ResumableUploads, id string, accept func(string) error, publish func(media.UploadProgress, io.Reader) (any, error)) error {
	writer.Header().Set("Tus-Resumable", resumableVersion)
	writer.Header().Set("Cache-Control", "no-store")
	params, err := json.Marshal(caller.Params)
	if err != nil {
		return err
	}
	scope := route.AppID + " " + route.Path + " " + string(params)
	scopeOwner := caller.Actor.ID
	switch request.Method {
	case http.MethodPost:
		return beginRouteUpload(writer, request, route.Upload, store, scopeOwner, scope, accept)
	case http.MethodHead:
		progress, err := store.Progress(id, scopeOwner, scope)
		if err != nil {
			return resumableFailure(err)
		}
		setUploadOffset(writer, progress.Offset)
		writer.Header().Set("Upload-Length", strconv.FormatInt(progress.Length, 10))
		writer.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		if err := store.WithUpload(id, scopeOwner, scope, (*media.ResumableUpload).Cancel); err != nil {
			return resumableFailure(err)
		}
		writer.WriteHeader(http.StatusNoContent)
	case http.MethodPatch:
		offset, err := resumablePartOffset(request)
		if err != nil {
			return err
		}
		return resumableFailure(store.WithUpload(id, scopeOwner, scope, func(upload *media.ResumableUpload) error {
			return writeRouteUploadPart(writer, request, route, upload, offset, publish)
		}))
	default:
		return &RouteFailure{Status: http.StatusMethodNotAllowed, Message: "Unsupported upload method."}
	}
	return nil
}

// beginRouteUpload validates the requested length and name and returns the new upload address.
func beginRouteUpload(writer http.ResponseWriter, request *http.Request, policy *RouteUpload, store *media.ResumableUploads, owner, scope string, accept func(string) error) error {
	name := resumableFileName(request.Header)
	if name == "" {
		return &RouteFailure{Status: http.StatusBadRequest, Message: "Send the file name in x-file-name or Upload-Metadata."}
	}
	length, err := strconv.ParseInt(strings.TrimSpace(request.Header.Get("Upload-Length")), 10, 64)
	if err != nil {
		return &RouteFailure{Status: http.StatusBadRequest, Message: "Send a positive Upload-Length."}
	}
	var progress media.UploadProgress
	maxBytes := policy.byteLimit(name)
	if policy.stream {
		if err := accept(name); err != nil {
			return err
		}
		progress, err = store.BeginStream(owner, scope, name, length, maxBytes)
	} else {
		progress, err = store.Begin(owner, scope, length, media.UploadOptions{Name: name, Kinds: policy.kinds, MaxBytes: maxBytes})
	}
	if err != nil {
		return resumableFailure(err)
	}
	address := strings.TrimSuffix(request.URL.EscapedPath(), "/") + "/" + progress.ID
	if request.URL.RawQuery != "" {
		address += "?" + request.URL.RawQuery
	}
	writer.Header().Set("Location", address)
	setUploadOffset(writer, 0)
	writer.WriteHeader(http.StatusCreated)
	return nil
}

// writeRouteUploadPart preserves the received prefix and commits a complete file with a stable receipt.
func writeRouteUploadPart(writer http.ResponseWriter, request *http.Request, route RouteContract,
	upload *media.ResumableUpload, offset int64, publish func(media.UploadProgress, io.Reader) (any, error)) error {
	progress := upload.Progress()
	if progress.Result != nil {
		return sendUploadReceipt(writer, http.StatusOK, progress.Offset, progress.Result)
	}
	if route.Upload.stream && len(route.Upload.kinds) == 0 {
		if err := upload.AppendStream(offset, request.Body); err != nil {
			return err
		}
	} else if err := upload.Append(offset, request.Body, route.Upload.kinds); err != nil {
		return err
	}
	progress = upload.Progress()
	if progress.Offset < progress.Length {
		setUploadOffset(writer, progress.Offset)
		writer.WriteHeader(http.StatusNoContent)
		return nil
	}
	file, err := upload.Open()
	if err != nil {
		return err
	}
	item, err := publish(progress, file)
	err = errors.Join(err, file.Close())
	var refused *media.UploadRefusal
	if errors.As(err, &refused) {
		return errors.Join(err, upload.Cancel())
	}
	if err != nil {
		return err
	}
	result, err := json.Marshal(item)
	if err != nil {
		return err
	}
	if err := upload.Finish(result); err != nil {
		return err
	}
	return sendUploadReceipt(writer, uploadStatus(route), progress.Offset, result)
}

// resumablePartOffset reads the protocol's byte offset without touching the request stream.
func resumablePartOffset(request *http.Request) (int64, error) {
	if request.Header.Get("Content-Type") != resumablePart {
		return 0, &RouteFailure{Status: http.StatusBadRequest, Message: "Send each part as " + resumablePart + "."}
	}
	offset, err := strconv.ParseInt(strings.TrimSpace(request.Header.Get("Upload-Offset")), 10, 64)
	if err != nil || offset < 0 || offset > 1<<53-1 {
		return 0, &RouteFailure{Status: http.StatusBadRequest, Message: "Send Upload-Offset."}
	}
	return offset, nil
}

// resumableFileName reads either the framework header or a tus metadata file name.
func resumableFileName(headers http.Header) string {
	if value := headers.Get("X-File-Name"); value != "" {
		if name, err := url.PathUnescape(value); err == nil && utf8.ValidString(name) {
			return name
		}
		return ""
	}
	for item := range strings.SplitSeq(headers.Get("Upload-Metadata"), ",") {
		key, encoded, _ := strings.Cut(strings.TrimSpace(item), " ")
		if key != "filename" && key != "name" {
			continue
		}
		if name, err := base64.StdEncoding.DecodeString(encoded); err == nil && utf8.Valid(name) {
			return string(name)
		}
		break
	}
	return ""
}

// setUploadOffset publishes the durable offset in the protocol header.
func setUploadOffset(writer http.ResponseWriter, offset int64) {
	writer.Header().Set("Upload-Offset", strconv.FormatInt(offset, 10))
}

// sendUploadReceipt returns the same JSON for a completed upload and a retry of its final request.
func sendUploadReceipt(writer http.ResponseWriter, status int, offset int64, result json.RawMessage) error {
	setUploadOffset(writer, offset)
	return sendUploadJSON(writer, status, result)
}

// sendUploadJSON writes the app's receipt for either upload transport.
func sendUploadJSON(writer http.ResponseWriter, status int, result []byte) error {
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	_, err := writer.Write(result)
	return err
}

// uploadStatus uses the success status declared by the route, defaulting to OK.
func uploadStatus(route RouteContract) int {
	if route.Status != 0 {
		return route.Status
	}
	return http.StatusOK
}

// resumableFailure maps declared staging failures to the existing public app error boundary.
func resumableFailure(err error) error {
	var refusal *media.UploadRefusal
	switch {
	case errors.Is(err, media.ErrUploadMissing):
		return &RouteFailure{Status: http.StatusNotFound, Message: "This upload has expired or was cancelled. Start it again."}
	case errors.Is(err, media.ErrUploadConflict):
		return &RouteFailure{Status: http.StatusConflict, Message: media.ErrUploadConflict.Error()}
	case errors.As(err, &refusal):
		return &RouteFailure{Status: http.StatusBadRequest, Message: refusal.Message}
	default:
		return err
	}
}
