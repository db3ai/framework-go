package apps

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"strings"
	"unicode/utf16"
)

// RouteActor is the authenticated identity and host-owned metadata seen by the handler.
type RouteActor struct {
	ID         string
	Reason     string
	Attributes map[string]any
}

// RouteCaller supplies identity and the scope supplied by the host's sign-in policy.
type RouteCaller struct {
	Actor  RouteActor
	Params map[string]string
}

// RouteCall contains the input shared by HTTP and agent callers.
type RouteCall struct {
	RouteCaller
	Query map[string]any
	Body  any
	// BodyPresent distinguishes a supplied JSON null from an omitted body.
	BodyPresent bool
}

// RouteFailure reports a deliberately public application refusal.
type RouteFailure struct {
	Status  int
	Message string
}

// Error exposes the declared message to the route transport.
func (failure *RouteFailure) Error() string { return failure.Message }

// RouteInvoker calls the app's authorized action and its request validation.
type RouteInvoker func(context.Context, RouteContract, RouteCall) (any, error)

// RouteToolAnswer is the text returned to an agent.
type RouteToolAnswer struct {
	Text    string
	Refused bool
}

// CallRouteTool sends a described action through the app's ordinary route handler.
func CallRouteTool(ctx context.Context, tool RouteTool, caller RouteCaller, arguments any, maxText int, invoke RouteInvoker) (RouteToolAnswer, error) {
	input, _ := arguments.(map[string]any)
	parameters := make(map[string]string, len(tool.Params)+len(caller.Params))
	for _, name := range tool.Params {
		value, ok := input[name].(string)
		if !ok || value == "" || len(utf16.Encode([]rune(value))) > 200 || strings.Contains(value, "/") {
			return RouteToolAnswer{Text: "Give " + name + " as an id.", Refused: true}, nil
		}
		parameters[name] = value
	}
	maps.Copy(parameters, caller.Params)
	caller.Params = parameters
	query, _ := input["query"].(map[string]any)
	body, bodyPresent := any(map[string]any{}), true
	if tool.Route.Method != http.MethodGet {
		if reason, ok := input["reason"].(string); ok {
			caller.Actor.Reason = takeRouteText(reason, 500)
		}
		if tool.Route.Input.Body != nil {
			body, bodyPresent = input["body"]
		} else if object, ok := input["body"].(map[string]any); ok {
			body = object
		}
	}
	result, err := invoke(ctx, tool.Route, RouteCall{RouteCaller: caller, Query: query, Body: body, BodyPresent: bodyPresent})
	if err != nil {
		var refusal *RouteFailure
		if errors.As(err, &refusal) {
			return RouteToolAnswer{Text: refusal.Message, Refused: true}, nil
		}
		return RouteToolAnswer{}, err
	}
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(result); err != nil {
		return RouteToolAnswer{}, err
	}
	if maxText <= 0 {
		maxText = 200_000
	}
	full := strings.TrimSuffix(text.String(), "\n")
	resultText := takeRouteText(full, maxText)
	if len(resultText) < len(full) {
		resultText += fmt.Sprintf("\n…cut at %d characters; narrow the query.", maxText)
	}
	return RouteToolAnswer{Text: resultText}, nil
}

// takeRouteText applies the same string units as the TypeScript tool limit.
func takeRouteText(value string, limit int) string {
	remaining := limit
	for index, char := range value {
		remaining -= utf16.RuneLen(char)
		if remaining < 0 {
			return value[:index]
		}
	}
	return value
}
