package apps

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// RouteMCPOptions configures the host authorization and published app tools.
type RouteMCPOptions struct {
	Origin       string
	ServerInfo   map[string]string
	Instructions string
	Tools        []RouteTool
	MaxText      int
	Authorize    func(*http.Request) (RouteCaller, error)
	Invoke       RouteInvoker
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  *string         `json:"method"`
	Params  map[string]any  `json:"params"`
}

// RouteMCP serves the pinned framework's stateless JSON tool transport.
func RouteMCP(options RouteMCPOptions) http.Handler {
	tools := make(map[string]RouteTool, len(options.Tools))
	for _, tool := range options.Tools {
		tools[tool.Name] = tool
	}
	listed := append([]RouteTool{}, options.Tools...)
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			writer.Header().Set("Allow", http.MethodPost)
			writer.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if origin := request.Header.Get("Origin"); origin != "" && origin != options.Origin {
			writeRPC(writer, 403, rpcError(nil, -32600, "This MCP server takes no calls from web pages."))
			return
		}
		caller, err := options.Authorize(request)
		if err != nil {
			var refusal *RouteFailure
			if errors.As(err, &refusal) {
				status := http.StatusUnauthorized
				if refusal.Status == http.StatusForbidden {
					status = http.StatusForbidden
				}
				writer.Header().Set("WWW-Authenticate", "Bearer")
				writeRPC(writer, status, rpcError(nil, -32001, refusal.Message))
			} else {
				writeRPC(writer, 500, rpcError(nil, -32603, "The request could not be completed."))
			}
			return
		}
		body := http.MaxBytesReader(writer, request.Body, 1_000_000)
		defer body.Close()
		decoder := json.NewDecoder(body)
		var message rpcRequest
		if err := decoder.Decode(&message); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				writeRPC(writer, 413, rpcError(nil, -32600, "Payload too large."))
				return
			}
			writeRPC(writer, 400, rpcError(nil, -32600, "Send one JSON-RPC 2.0 request."))
			return
		}
		if decoder.Decode(new(any)) != io.EOF || message.JSONRPC != "2.0" || message.Method == nil {
			writeRPC(writer, 400, rpcError(nil, -32600, "Send one JSON-RPC 2.0 request."))
			return
		}
		if message.ID == nil {
			writer.WriteHeader(http.StatusAccepted)
			return
		}
		result, status := answerMCP(request, message, caller, options, tools, listed)
		writeRPC(writer, status, result)
	})
}

// answerMCP routes one authorized protocol request to discovery or the app action.
func answerMCP(request *http.Request, message rpcRequest, caller RouteCaller, options RouteMCPOptions, tools map[string]RouteTool, listed []RouteTool) (map[string]any, int) {
	var result any
	switch *message.Method {
	case "initialize":
		version := "2025-06-18"
		if message.Params["protocolVersion"] == "2025-03-26" {
			version = "2025-03-26"
		}
		startup := map[string]any{"protocolVersion": version, "capabilities": map[string]any{"tools": map[string]bool{"listChanged": false}}, "serverInfo": options.ServerInfo}
		if options.Instructions != "" {
			startup["instructions"] = options.Instructions
		}
		result = startup
	case "ping":
		result = map[string]any{}
	case "tools/list":
		result = map[string]any{"tools": listed}
	case "tools/call":
		name, _ := message.Params["name"].(string)
		tool, known := tools[name]
		answer := RouteToolAnswer{Text: fmt.Sprintf("There is no tool called %s.", name), Refused: true}
		if known {
			var err error
			answer, err = CallRouteTool(request.Context(), tool, caller, message.Params["arguments"], options.MaxText, options.Invoke)
			if err != nil {
				return rpcError(message.ID, -32603, "The request could not be completed."), 500
			}
		}
		content := map[string]any{"content": []map[string]string{{"type": "text", "text": answer.Text}}}
		if answer.Refused {
			content["isError"] = true
		}
		result = content
	default:
		return rpcError(message.ID, -32601, fmt.Sprintf("There is no method %s.", *message.Method)), 200
	}
	return map[string]any{"jsonrpc": "2.0", "id": message.ID, "result": result}, 200
}

// rpcError builds an error receipt without leaking the request body.
func rpcError(id json.RawMessage, code int, message string) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": message}}
}

// writeRPC emits one JSON reply for the request.
func writeRPC(writer http.ResponseWriter, status int, value map[string]any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}
