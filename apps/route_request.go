package apps

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"github.com/db3ai/framework-go/server"
)

// WithInputPrivacy applies the route's private body policy before it admits or reads input.
func (route RouteContract) WithInputPrivacy(handler http.HandlerFunc) http.HandlerFunc {
	if !route.SecretInput {
		return handler
	}
	return func(writer http.ResponseWriter, request *http.Request) {
		server.HideRequestBody(request)
		handler(writer, request)
	}
}

// RouteRequestOptions controls the boundary for HTTP JSON inputs.
type RouteRequestOptions struct {
	// RequireJSON requires the application/json media type even for an empty request.
	RequireJSON bool
	// MaxBytes bounds the request body, defaulting to 1 MiB.
	MaxBytes int64
}

// ReadRouteRequest translates one bounded HTTP JSON request to the same raw inputs as a tool call.
// The caller and path bindings must already come from the server's authentication and router.
func ReadRouteRequest(writer http.ResponseWriter, request *http.Request, caller RouteCaller, options RouteRequestOptions) (RouteCall, error) {
	call, err := routeRequestInputs(request, caller)
	if err != nil {
		return RouteCall{}, err
	}
	bodyEmpty := request.Body == nil || request.Body == http.NoBody
	mediaType, _, _ := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if mediaType != "application/json" && (!bodyEmpty || options.RequireJSON) {
		return RouteCall{}, &RouteFailure{Status: http.StatusBadRequest, Message: "Send JSON."}
	}
	if bodyEmpty {
		return call, nil
	}
	if options.MaxBytes <= 0 {
		options.MaxBytes = 1 << 20
	}
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, options.MaxBytes))
	decoder.UseNumber()
	if err := decoder.Decode(&call.Body); err != nil {
		return RouteCall{}, routeJSONFailure(err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return RouteCall{}, routeJSONFailure(err)
	}
	call.BodyPresent = true
	return call, nil
}

// routeRequestInputs resolves request metadata without reading its body.
func routeRequestInputs(request *http.Request, caller RouteCaller) (RouteCall, error) {
	// A literal semicolon is ordinary query data in the web and Rust adapters.
	query, err := url.ParseQuery(strings.ReplaceAll(request.URL.RawQuery, ";", "%3B"))
	if err != nil {
		return RouteCall{}, &RouteFailure{Status: http.StatusBadRequest, Message: "Invalid query string."}
	}
	call := RouteCall{RouteCaller: caller, Query: make(map[string]any, len(query))}
	for key, values := range query {
		if len(values) == 1 {
			call.Query[key] = values[0]
		} else {
			call.Query[key] = values
		}
	}
	return call, nil
}

// parseRouteMediaInputs checks path and query without interpreting a stream as a JSON body.
func parseRouteMediaInputs(route RouteContract, call RouteCall) (RouteArguments, error) {
	input := route.Input
	input.bodyParser = nil
	return input.Parse(call)
}

// routeJSONFailure makes transport failures public without returning submitted bytes.
func routeJSONFailure(err error) *RouteFailure {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return &RouteFailure{Status: http.StatusRequestEntityTooLarge, Message: "Request body is too large."}
	}
	return &RouteFailure{Status: http.StatusBadRequest, Message: "Send a valid JSON body."}
}
