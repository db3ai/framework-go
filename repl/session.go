package repl

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"regexp"

	"github.com/db3ai/framework-go/db"
)

// Method is a trusted developer operation bound by the application to its live services.
type Method func(context.Context, json.RawMessage) (any, error)

// Session attaches the console to the app's configured database and code-owned models.
// The caller opens and closes its database and other resources.
type Session struct {
	Directory string
	Database  db.Connection
	Models    map[string]*db.Model
	Methods   map[string]Method
}

type request struct {
	ID     uint64          `json:"id"`
	Action string          `json:"action"`
	Model  string          `json:"model"`
	Name   string          `json:"name"`
	Data   json.RawMessage `json:"data"`
	Result string          `json:"result"`
	Key    any             `json:"key"`
	Values map[string]any  `json:"values"`
	Where  []struct {
		Field string `json:"field"`
		Value any    `json:"value"`
	} `json:"where"`
	Order []struct {
		Field     string `json:"field"`
		Direction string `json:"direction"`
	} `json:"order"`
	Limit *int `json:"limit"`
}

type response struct {
	ID    uint64 `json:"id"`
	Value any    `json:"value"`
	Error string `json:"error,omitempty"`
}

var modelName = regexp.MustCompile(`^[A-Za-z_$][A-Za-z0-9_$]*$`)

// Serve answers structured requests until the terminal closes its input.
// The streams carry tool messages exclusively; app diagnostics belong on stderr.
func (session Session) Serve(ctx context.Context, input io.Reader, output io.Writer) error {
	for name, model := range session.Models {
		if model == nil || !modelName.MatchString(name) || name == "app" || name == "models" {
			return fmt.Errorf("invalid or reserved console model name %q", name)
		}
	}
	lines := bufio.NewScanner(input)
	lines.Buffer(make([]byte, 4096), math.MaxInt)
	encoder := json.NewEncoder(output)
	for lines.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var message request
		if err := json.Unmarshal(lines.Bytes(), &message); err != nil {
			return fmt.Errorf("invalid console request: %w", err)
		}
		value, err := session.execute(ctx, message)
		reply := response{ID: message.ID}
		if err != nil {
			reply.Error = err.Error()
		} else {
			reply.Value = value
		}
		if err := encoder.Encode(reply); err != nil {
			return err
		}
	}
	return lines.Err()
}

// execute resolves app operations through the registered native model or method.
func (session Session) execute(ctx context.Context, message request) (any, error) {
	switch message.Action {
	case "describe":
		models := make(map[string]map[string]string, len(session.Models))
		for name, model := range session.Models {
			models[name] = map[string]string{"primaryKey": model.PrimaryKey()}
		}
		return map[string]any{"directory": session.Directory, "models": models}, nil
	case "call":
		method := session.Methods[message.Name]
		if method == nil {
			return nil, fmt.Errorf("unknown app console method %q", message.Name)
		}
		return method(ctx, message.Data)
	case "query", "save":
		model, ok := session.Models[message.Model]
		if !ok {
			return nil, fmt.Errorf("unknown console model %q", message.Model)
		}
		if message.Action == "save" {
			return session.save(ctx, model, message)
		}
		return session.query(ctx, model, message)
	default:
		return nil, fmt.Errorf("unknown console operation %q", message.Action)
	}
}
