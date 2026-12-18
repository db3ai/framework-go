package apps

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/media"
)

// OpenAPIInfo labels the reference and its advertised contract version.
type OpenAPIInfo struct {
	Title       string `json:"title"`
	Version     string `json:"version"`
	Description string `json:"description"`
}

// OpenAPIOptions controls how a mounted app table is projected.
type OpenAPIOptions struct {
	Info  OpenAPIInfo
	Mount string
	Tools []RouteTool
	Tag   func(RouteContract) string
}

// OpenAPIDocument is the description shared by machine and Markdown readers.
type OpenAPIDocument struct {
	OpenAPI    string                          `json:"openapi"`
	Info       OpenAPIInfo                     `json:"info"`
	Tags       []map[string]string             `json:"tags"`
	Paths      map[string]map[string]Operation `json:"paths"`
	Components map[string]any                  `json:"components"`
	pathOrder  []string
	verbs      map[string][]string
}

// Operation is a mounted action's OpenAPI description.
type Operation struct {
	ID          string           `json:"operationId"`
	Tags        []string         `json:"tags"`
	Summary     string           `json:"summary,omitempty"`
	Risk        RouteRisk        `json:"x-db3-risk,omitempty"`
	Tool        string           `json:"x-db3-tool,omitempty"`
	Parameters  []map[string]any `json:"parameters,omitempty"`
	Upload      *UploadPolicy    `json:"x-db3-upload,omitempty"`
	RequestBody *RequestBody     `json:"requestBody,omitempty"`
	Responses   map[string]any   `json:"responses"`
}

// UploadPolicy advertises the route's file chooser extensions and byte limit.
type UploadPolicy struct {
	Accept         string                     `json:"accept"`
	MaxBytes       int64                      `json:"maxBytes"`
	MaxBytesByType map[media.UploadKind]int64 `json:"maxBytesByType,omitempty"`
}

// RequestBody describes a JSON input or a single raw upload.
type RequestBody struct {
	Required    bool                      `json:"required"`
	Description string                    `json:"description,omitempty"`
	Content     map[string]map[string]any `json:"content"`
}

// RouteOpenAPI describes mounted actions with their risk, schema and tool bindings.
func RouteOpenAPI(entries []RouteContract, options OpenAPIOptions) OpenAPIDocument {
	document := OpenAPIDocument{
		OpenAPI: "3.1.0", Info: options.Info, Tags: make([]map[string]string, 0),
		Paths: make(map[string]map[string]Operation), Components: routeErrorComponents(),
		verbs: make(map[string][]string),
	}
	document.Info.Description = routeRiskDescription(document.Info.Description)
	tools := make(map[string]string, len(options.Tools))
	for _, tool := range options.Tools {
		tools[tool.Route.Method+" "+RoutePath(tool.Route, options.Mount)] = tool.Name
	}
	seen := make(map[string]bool)
	for _, entry := range entries {
		tag := entry.AppID
		if options.Tag != nil {
			tag = options.Tag(entry)
		}
		if !seen[tag] {
			document.Tags = append(document.Tags, map[string]string{"name": tag})
			seen[tag] = true
		}
		path := RoutePath(entry, options.Mount)
		if document.Paths[path] == nil {
			document.Paths[path] = make(map[string]Operation)
			document.pathOrder = append(document.pathOrder, path)
		}
		method := strings.ToLower(entry.Method)
		if _, known := document.Paths[path][method]; !known {
			document.verbs[path] = append(document.verbs[path], method)
		}
		document.Paths[path][method] = describeOperation(entry, tag, tools[entry.Method+" "+path])
	}
	return document
}

// describeOperation preserves the request shape and the configured success status.
func describeOperation(route RouteContract, tag, tool string) Operation {
	status := route.Status
	if status == 0 {
		status = 200
	}
	operation := Operation{
		ID: operationID(route), Tags: []string{tag}, Summary: route.Summary, Risk: route.Risk, Tool: tool,
		Parameters: describeParameters(route),
		Responses:  map[string]any{strconv.Itoa(status): map[string]any{"description": "Done"}, "default": map[string]any{"$ref": "#/components/responses/Error"}},
	}
	if route.Upload != nil {
		operation.Upload = &UploadPolicy{
			Accept: route.Upload.Accept, MaxBytes: route.Upload.MaxBytes,
			MaxBytesByType: maps.Clone(route.Upload.typeLimits),
		}
		operation.Parameters = append(operation.Parameters, map[string]any{
			"name": "x-file-name", "in": "header", "required": true,
			"description": "File name, URI-encoded; its extension decides the kind.",
			"schema":      map[string]any{"type": "string"},
		})
		accept := route.Upload.Accept
		if accept == "" {
			accept = "any kind"
		}
		operation.RequestBody = &RequestBody{Required: true, Description: fmt.Sprintf("One file of at most %d bytes: %s", route.Upload.MaxBytes, accept),
			Content: map[string]map[string]any{"application/octet-stream": {"schema": map[string]any{"type": "string", "format": "binary"}}}}
	}
	if route.Input.Body != nil {
		operation.RequestBody = &RequestBody{Required: true, Content: map[string]map[string]any{"application/json": {"schema": route.Input.Body}}}
	}
	return operation
}

// describeParameters describes the actual named segments and declared query parameters.
func describeParameters(route RouteContract) []map[string]any {
	var parameters []map[string]any
	pathFields := schemaProperties(route.Input.Params)
	for _, name := range routeParameters(route.Path) {
		schema, found := pathFields[name]
		if !found {
			schema = map[string]any{"type": "string"}
		}
		parameters = append(parameters, map[string]any{"name": name, "in": "path", "required": true, "schema": schema})
	}
	queryFields := schemaProperties(route.Input.Query)
	required := requiredProperties(route.Input.Query)
	for _, name := range slices.Sorted(maps.Keys(queryFields)) {
		parameters = append(parameters, map[string]any{"name": name, "in": "query", "required": required[name], "schema": queryFields[name]})
	}
	return parameters
}

// routeRiskDescription explains the same ordered risk levels on all reference surfaces.
func routeRiskDescription(intro string) string {
	var parts []string
	for _, risk := range routeRisks {
		parts = append(parts, fmt.Sprintf("`%s`: %s", risk.name, risk.meaning))
	}
	explanation := "Each route says how much a call can change in `x-db3-risk`. " + strings.Join(parts, " ")
	if intro != "" {
		return intro + "\n\n" + explanation
	}
	return explanation
}

// routeErrorComponents describes the expected public error envelope.
func routeErrorComponents() map[string]any {
	return map[string]any{"responses": map[string]any{"Error": map[string]any{
		"description": "Refused, with `{ message }` saying why",
		"content": map[string]any{"application/json": map[string]any{"schema": map[string]any{
			"type": "object", "properties": map[string]any{"message": map[string]any{"type": "string"}}, "required": []string{"message"},
		}}},
	}}}
}

// RouteReference renders human-readable Markdown from the same OpenAPI document.
func RouteReference(spec OpenAPIDocument, intro, mount string) string {
	lines := []string{"# " + spec.Info.Title, ""}
	if intro != "" {
		lines = append(lines, intro, "")
	}
	lines = append(lines, "| Risk | Meaning |", "| --- | --- |")
	for _, risk := range routeRisks {
		lines = append(lines, fmt.Sprintf("| `%s` | %s |", risk.name, risk.meaning))
	}
	sections := make(map[string][]string)
	order := make([]string, 0, len(spec.Tags))
	for _, tag := range spec.Tags {
		name := tag["name"]
		sections[name] = nil
		order = append(order, name)
	}
	for _, path := range referenceKeys(spec.pathOrder, spec.Paths) {
		for _, method := range referenceKeys(spec.verbs[path], spec.Paths[path]) {
			operation := spec.Paths[path][method]
			section := "Other"
			if len(operation.Tags) > 0 {
				section = operation.Tags[0]
			}
			if _, exists := sections[section]; !exists {
				order = append(order, section)
			}
			sections[section] = append(sections[section], operationRow(method, path, mount, operation))
		}
	}
	for _, name := range order {
		if rows := sections[name]; len(rows) > 0 {
			lines = append(lines, "", "## "+name, "", "| Route | Risk | Tool | What it does |", "| --- | --- | --- | --- |")
			lines = append(lines, rows...)
		}
	}
	return strings.Join(lines, "\n") + "\n"
}

// referenceKeys preserves declaration order and still renders edits to the document.
func referenceKeys[Value any](declared []string, entries map[string]Value) []string {
	keys := make([]string, 0, len(entries))
	seen := make(map[string]bool, len(declared))
	for _, key := range declared {
		if _, present := entries[key]; present {
			keys = append(keys, key)
			seen[key] = true
		}
	}
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		if !seen[key] {
			keys = append(keys, key)
		}
	}
	return keys
}

// operationRow formats one operation and its body fields in a Markdown table.
func operationRow(method, path, mount string, operation Operation) string {
	shown := strings.TrimPrefix(path, mount)
	if shown == "" {
		shown = "/"
	}
	text := operation.Summary
	if operation.RequestBody != nil {
		schema, _ := operation.RequestBody.Content["application/json"]["schema"].(map[string]any)
		properties := schemaProperties(schema)
		required := requiredProperties(schema)
		fields := make([]string, 0, len(properties))
		for _, name := range slices.Sorted(maps.Keys(properties)) {
			field := code(name)
			if !required[name] {
				field += "?"
			}
			if property, ok := properties[name].(map[string]any); ok {
				if kind, ok := property["type"].(string); ok {
					field += " (" + kind + ")"
				}
			}
			fields = append(fields, field)
		}
		if len(fields) > 0 {
			text = strings.TrimSpace(text + " Body: " + strings.Join(fields, ", ") + ".")
		}
	}
	text = strings.NewReplacer("|", "\\|", "\n", " ").Replace(text)
	return fmt.Sprintf("| `%s %s` | %s | %s | %s |", strings.ToUpper(method), shown, code(string(operation.Risk)), code(operation.Tool), text)
}

// code marks a non-empty table value as an inline code span.
func code(value string) string {
	if value == "" {
		return ""
	}
	return "`" + value + "`"
}
