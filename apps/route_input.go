package apps

import (
	"encoding/json"
	"net/http"
	"strings"
)

// RouteValue carries a raw or decoded input, including an explicitly supplied JSON null.
type RouteValue struct {
	Value   any
	Present bool
}

// Kind returns the JSON type name used in public input diagnostics.
func (value RouteValue) Kind() string {
	switch value.Value.(type) {
	case nil:
		if !value.Present {
			return "undefined"
		}
		return "null"
	case string:
		return "string"
	case bool:
		return "boolean"
	case float32, float64, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, json.Number:
		return "number"
	case []any, []string:
		return "array"
	default:
		return "object"
	}
}

// RouteInputIssue gives a public message and its path relative to the request part.
type RouteInputIssue struct {
	Path    []string
	Message string
}

// RouteParser validates and optionally transforms one request part before the action runs.
type RouteParser func(RouteValue) (RouteValue, *RouteInputIssue)

// RouteArguments holds the parsed path, query and body without changing the verified caller.
type RouteArguments struct {
	Params RouteValue
	Query  RouteValue
	Body   RouteValue
}

// WithParams binds the advertised path schema to its parser.
func (input RouteInput) WithParams(schema map[string]any, parser RouteParser) RouteInput {
	input.Params, input.paramsParser = schema, parser
	return input
}

// WithQuery binds the advertised query schema to its parser.
func (input RouteInput) WithQuery(schema map[string]any, parser RouteParser) RouteInput {
	input.Query, input.queryParser = schema, parser
	return input
}

// WithBody binds the advertised body schema to its parser.
func (input RouteInput) WithBody(schema map[string]any, parser RouteParser) RouteInput {
	input.Body, input.bodyParser = schema, parser
	return input
}

// Parse checks path, query and body in order after the host has authorized the caller.
func (input RouteInput) Parse(call RouteCall) (RouteArguments, error) {
	params := make(map[string]any, len(call.Params))
	for name, value := range call.Params {
		params[name] = value
	}
	query := call.Query
	if query == nil {
		query = map[string]any{}
	}
	var parsed RouteArguments
	var err error
	parsed.Params, err = parseRoutePart("params", input.paramsParser, RouteValue{Value: params, Present: true})
	if err != nil {
		return RouteArguments{}, err
	}
	parsed.Query, err = parseRoutePart("query", input.queryParser, RouteValue{Value: query, Present: true})
	if err != nil {
		return RouteArguments{}, err
	}
	parsed.Body, err = parseRoutePart("body", input.bodyParser, RouteValue{Value: call.Body, Present: call.BodyPresent || call.Body != nil})
	if err != nil {
		return RouteArguments{}, err
	}
	return parsed, nil
}

// parseRoutePart attaches the request part to a parser's first public diagnostic.
func parseRoutePart(part string, parser RouteParser, value RouteValue) (RouteValue, error) {
	if parser == nil {
		return value, nil
	}
	result, issue := parser(value)
	if issue == nil {
		return result, nil
	}
	path := strings.Join(append([]string{part}, issue.Path...), ".")
	return RouteValue{}, &RouteFailure{Status: http.StatusBadRequest, Message: path + ": " + issue.Message}
}
