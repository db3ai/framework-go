package apps

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
)

// RouteTool is the public descriptor of one app route offered to an agent.
type RouteTool struct {
	Route       RouteContract   `json:"-"`
	Params      []string        `json:"-"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema map[string]any  `json:"inputSchema"`
	Annotations ToolAnnotations `json:"annotations"`
}

// ToolAnnotations conveys route effects in the discovery document.
type ToolAnnotations struct {
	Title           string `json:"title"`
	ReadOnlyHint    bool   `json:"readOnlyHint"`
	DestructiveHint bool   `json:"destructiveHint"`
}

// RouteToolOptions chooses the risks and caller-bound parameters exposed to agents.
type RouteToolOptions struct {
	// A nil list offers read only. An empty list offers zero routes.
	Risks []RouteRisk
	// Fixed parameters are supplied by the host identity and omitted from tool arguments.
	Fixed []string
	// Include applies a host-specific filter after checking risk and transport.
	Include func(RouteContract) bool
}

// RouteTools projects agent tool names and schemas from the mounted route table.
func RouteTools(entries []RouteContract, options RouteToolOptions) ([]RouteTool, error) {
	risks := options.Risks
	if risks == nil {
		risks = []RouteRisk{RouteRead}
	}
	tools := make([]RouteTool, 0)
	seen := make(map[string]RouteContract)
	for _, entry := range entries {
		if entry.Summary == "" || entry.Risk == "" || entry.Upload != nil || entry.Download || !slices.Contains(risks, entry.Risk) ||
			options.Include != nil && !options.Include(entry) {
			continue
		}
		tool := describeTool(entry, options.Fixed)
		if previous, found := seen[tool.Name]; found {
			return nil, fmt.Errorf("routes %s %s and %s %s both use tool %q", previous.Method, previous.Path, entry.Method, entry.Path, tool.Name)
		}
		seen[tool.Name] = entry
		tools = append(tools, tool)
	}
	return tools, nil
}

// describeTool preserves declared input schemas and the parameters an agent may supply.
func describeTool(route RouteContract, fixed []string) RouteTool {
	parameters := slices.DeleteFunc(routeParameters(route.Path), func(name string) bool { return slices.Contains(fixed, name) })
	declared := schemaProperties(route.Input.Params)
	properties := make(map[string]any, len(parameters)+2)
	for _, name := range parameters {
		schema, exists := declared[name]
		if !exists {
			schema = map[string]any{"type": "string", "description": "The " + name + "'s id."}
		}
		properties[name] = schema
	}
	if route.Method == http.MethodGet {
		query := route.Input.Query
		if query == nil {
			query = map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}, "description": "Query string options the description names."}
		}
		properties["query"] = query
	} else {
		body := route.Input.Body
		if body == nil {
			body = map[string]any{"type": "object", "description": "The request body the description names."}
		}
		properties["body"] = body
		properties["reason"] = map[string]any{"type": "string", "maxLength": 500, "description": "Why you are making this change, for the people who review it."}
	}
	name := routeToolName(route, fixed)
	return RouteTool{
		Route: route, Params: parameters, Name: name, Description: route.Summary,
		InputSchema: map[string]any{"type": "object", "properties": properties, "required": parameters, "additionalProperties": false},
		Annotations: ToolAnnotations{Title: strings.ReplaceAll(name, "_", " "),
			ReadOnlyHint: route.Risk == RouteRead || route.Risk == RoutePrivate, DestructiveHint: route.Risk == RouteDestructive},
	}
}

// routeToolName omits path segments associated with parameters owned by the caller.
func routeToolName(route RouteContract, fixed []string) string {
	parts := strings.Split(strings.Trim(route.Path, "/"), "/")
	words := make([]string, 0, len(parts))
	for index, part := range parts {
		if _, parameter := strings.CutPrefix(part, ":"); parameter {
			continue
		}
		if index+1 < len(parts) {
			if name, parameter := strings.CutPrefix(parts[index+1], ":"); parameter && slices.Contains(fixed, name) {
				continue
			}
		}
		words = append(words, part)
	}
	name := strings.Join(words, "_")
	if name == "" {
		name = route.AppID
	}
	name = strings.Map(func(char rune) rune {
		if char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '_' {
			return char
		}
		return '_'
	}, name)
	if route.Method != http.MethodGet {
		return strings.ToLower(route.Method) + "_" + name
	}
	return name
}
