package apps

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode"

	"github.com/db3ai/framework-go/media"
)

// RouteInput describes the JSON Schema accepted in each part of an app request.
type RouteInput struct {
	Params map[string]any
	Query  map[string]any
	Body   map[string]any

	paramsParser RouteParser
	queryParser  RouteParser
	bodyParser   RouteParser
}

// RouteUpload describes and bounds a managed upload or an app-owned file stream.
type RouteUpload struct {
	Accept     string
	MaxBytes   int64
	kinds      []media.UploadKind
	folderPath string
	stream     bool
	typeLimits map[media.UploadKind]int64
}

// NewStreamRouteUpload declares an app-owned writer. An empty kind list accepts any file name.
func NewStreamRouteUpload(maxBytes int64, kinds ...media.UploadKind) (*RouteUpload, error) {
	if len(kinds) == 0 {
		if maxBytes < 1 {
			return nil, errors.New("upload byte limit must be positive")
		}
		return &RouteUpload{MaxBytes: maxBytes, stream: true}, nil
	}
	upload, err := NewRouteUpload(kinds, maxBytes, "")
	if err != nil {
		return nil, err
	}
	upload.stream = true
	return upload, nil
}

// WithTypeLimits gives selected allowed file kinds their own positive byte limits.
func (upload RouteUpload) WithTypeLimits(limits map[media.UploadKind]int64) (*RouteUpload, error) {
	for kind, limit := range limits {
		if limit < 1 || !slices.Contains(upload.kinds, kind) {
			return nil, errors.New("upload limits require an allowed kind and a positive byte limit")
		}
	}
	upload.typeLimits = maps.Clone(limits)
	return &upload, nil
}

// byteLimit resolves any declared limit for the file's extension.
func (upload *RouteUpload) byteLimit(name string) int64 {
	if len(upload.typeLimits) != 0 {
		kind, err := media.UploadKindForName(strings.TrimSpace(name), upload.kinds)
		if limit := upload.typeLimits[kind]; err == nil && limit != 0 {
			return limit
		}
	}
	return upload.MaxBytes
}

// NewRouteUpload shares one executable file policy with the generated reference.
func NewRouteUpload(kinds []media.UploadKind, maxBytes int64, folderPath string) (*RouteUpload, error) {
	if maxBytes <= 0 {
		return nil, errors.New("upload byte limit must be positive")
	}
	accept, err := media.UploadAccept(kinds)
	if err != nil {
		return nil, err
	}
	return &RouteUpload{Accept: accept, MaxBytes: maxBytes, kinds: slices.Clone(kinds), folderPath: folderPath}, nil
}

// RouteContract describes the same app action the HTTP host mounts.
// Path is relative to AppID and uses colon-prefixed parameters.
type RouteContract struct {
	AppID string
	RouteDescription
	Summary  string
	Risk     RouteRisk
	Status   int
	Input    RouteInput
	Upload   *RouteUpload
	Download bool
	// SecretInput hides the request body from capture when the route is mounted with WithInputPrivacy.
	SecretInput bool `json:"-"`
}

// RouteRisk describes an action's effect for reference readers and tool admission.
type RouteRisk string

const (
	// RouteRead reads app status.
	RouteRead RouteRisk = "read"
	// RoutePrivate reads people's data or secrets.
	RoutePrivate RouteRisk = "private"
	// RouteChange changes something that can be changed back.
	RouteChange RouteRisk = "change"
	// RouteRisky can affect money, infrastructure or access.
	RouteRisky RouteRisk = "risky"
	// RouteDestructive deletes or overwrites something permanently.
	RouteDestructive RouteRisk = "destructive"
)

var routeRisks = []struct {
	name    RouteRisk
	meaning string
}{
	{RouteRead, "Reads the app's own state, such as what exists and its status."},
	{RoutePrivate, "Reads people's data or secrets, such as records, messages or key values."},
	{RouteChange, "Changes something that can be changed back."},
	{RouteRisky, "Costs money, interrupts a service, opens access or changes an address."},
	{RouteDestructive, "Deletes or overwrites what can't be brought back."},
}

// RoutePattern returns the mounted path with its canonical colon parameters.
func RoutePattern(entry RouteContract, mount string) string {
	if mount == "" {
		mount = "/api/apps"
	}
	if entry.Path == "/" {
		return mount + "/" + entry.AppID
	}
	return mount + "/" + entry.AppID + entry.Path
}

// RoutePath formats a mounted app path for net/http and OpenAPI.
func RoutePath(entry RouteContract, mount string) string {
	parts := strings.Split(RoutePattern(entry, mount), "/")
	for index, part := range parts {
		if name, parameter := strings.CutPrefix(part, ":"); parameter {
			parts[index] = "{" + name + "}"
		}
	}
	return strings.Join(parts, "/")
}

// routeParameters returns path parameters in declaration order.
func routeParameters(path string) []string {
	parameters := make([]string, 0)
	for part := range strings.SplitSeq(path, "/") {
		if name, parameter := strings.CutPrefix(part, ":"); parameter {
			parameters = append(parameters, name)
		}
	}
	return parameters
}

// operationID produces the operation name shared with the TypeScript manifest.
func operationID(entry RouteContract) string {
	var id strings.Builder
	id.WriteString(strings.ToLower(entry.Method))
	for _, part := range strings.FieldsFunc(entry.AppID+entry.Path, func(char rune) bool {
		return !(char >= '0' && char <= '9' || char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z')
	}) {
		id.WriteRune(unicode.ToUpper(rune(part[0])))
		id.WriteString(part[1:])
	}
	return id.String()
}

// schemaProperties reads an object schema's property definitions.
func schemaProperties(schema map[string]any) map[string]any {
	properties, _ := schema["properties"].(map[string]any)
	return properties
}

// requiredProperties accepts both authored slices and decoded JSON arrays.
func requiredProperties(schema map[string]any) map[string]bool {
	required := make(map[string]bool)
	switch values := schema["required"].(type) {
	case []string:
		for _, name := range values {
			required[name] = true
		}
	case []any:
		for _, entry := range values {
			if name, ok := entry.(string); ok {
				required[name] = true
			}
		}
	}
	return required
}
