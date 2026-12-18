package ai

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image/png"
	"slices"
)

const (
	computerToolName           = "computer"
	maxComputerScreenshotBytes = 8 << 20
	maxComputerHistoryBytes    = 24 << 20
	maxComputerArgumentBytes   = 192 << 10
)

// ErrComputerInterrupted stops an unsafe retry or a call that requires human review.
var ErrComputerInterrupted = errors.New("computer tool needs a new authorized browser run")

// ComputerPoint locates an action in the original screenshot coordinate space.
type ComputerPoint struct {
	X int `json:"x"`
	Y int `json:"y"`
}

// ComputerAction is a checked action belonging to the current application-owned browser.
type ComputerAction struct {
	Type    string          `json:"type"`
	X       int             `json:"x"`
	Y       int             `json:"y"`
	Button  string          `json:"button,omitempty"`
	ScrollX int             `json:"scroll_x"`
	ScrollY int             `json:"scroll_y"`
	Text    string          `json:"text"`
	Keys    []string        `json:"keys,omitempty"`
	Path    []ComputerPoint `json:"path,omitempty"`
}

// ComputerSafetyCheck is an opaque provider review request. Only the app can authorize it.
type ComputerSafetyCheck struct {
	ID      string `json:"id"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// ComputerDriver owns the bound session. It enforces origin, page and action policy independently.
type ComputerDriver interface {
	Act(context.Context, ComputerAction) error
	Screenshot(context.Context) ([]byte, error)
}

// ComputerToolConfig specifies the original screenshot size and optional preview protocol.
type ComputerToolConfig struct {
	Width   int
	Height  int
	Preview bool
}

// ComputerTool binds an existing browser to the native Responses tool. The app closes its browser.
type ComputerTool struct {
	ComputerToolConfig
	Driver ComputerDriver
	// Approve is called with the full batch's pending checks before any action. A nil hook stops the run.
	Approve func(context.Context, []ComputerSafetyCheck) error
}

type computerPlan struct {
	ID      string                `json:"id"`
	CallID  string                `json:"call_id"`
	Action  json.RawMessage       `json:"action"`
	Actions []json.RawMessage     `json:"actions"`
	Checks  []ComputerSafetyCheck `json:"pending_safety_checks"`
}

type computerOutput struct {
	bytes  []byte
	checks []ComputerSafetyCheck
}

// computerRun owns each turn's viewport state and resource limits.
type computerRun struct {
	tool        *ComputerTool
	observed    bool
	actionsLeft int
	bytesLeft   int
}

// valid confirms a bounded viewport before sending tools to the provider.
func (config ComputerToolConfig) valid() bool {
	return config.Width > 0 && config.Width <= 4096 && config.Height > 0 && config.Height <= 4096
}

// wire selects the current or legacy browser tool contract for the configured model.
func (config ComputerToolConfig) wire() any {
	if config.Preview {
		return map[string]any{"type": "computer_use_preview", "environment": "browser", "display_width": config.Width, "display_height": config.Height}
	}
	return map[string]string{"type": computerToolName}
}

// point confines an action to the exact dimensions of its source screenshot.
func (config ComputerToolConfig) point(point ComputerPoint) bool {
	return point.X >= 0 && point.X < config.Width && point.Y >= 0 && point.Y < config.Height
}

// decode verifies the complete provider batch before a browser driver can act on it.
func (run *computerRun) decode(call ToolCall) ([]ComputerAction, []ComputerSafetyCheck, error) {
	var plan computerPlan
	if len(call.Argument) > maxComputerArgumentBytes || json.Unmarshal(call.Argument, &plan) != nil ||
		plan.CallID != call.ID || len(call.ID) > 200 || len(plan.ID) > 200 || len(plan.Checks) > 8 {
		return nil, nil, ErrComputerInterrupted
	}
	raw := plan.Actions
	if len(raw) == 0 && len(plan.Action) != 0 {
		raw = []json.RawMessage{plan.Action}
	}
	if len(raw) == 0 || len(raw) > min(32, run.actionsLeft) {
		return nil, nil, ErrComputerInterrupted
	}
	for _, check := range plan.Checks {
		if check.ID == "" || len(check.ID) > 200 || len(check.Code) > 200 || len(check.Message) > 4096 {
			return nil, nil, ErrComputerInterrupted
		}
	}
	actions := make([]ComputerAction, 0, len(raw))
	observed := run.observed
	for _, input := range raw {
		action, err := run.tool.action(input)
		if err != nil || !observed && action.Type != "screenshot" {
			return nil, nil, ErrComputerInterrupted
		}
		if action.Type == "screenshot" {
			observed = true
		}
		actions = append(actions, action)
	}
	return actions, plan.Checks, nil
}

// action validates the supported provider operations and their bounded arguments.
func (tool *ComputerTool) action(raw json.RawMessage) (ComputerAction, error) {
	var wire struct {
		ComputerAction
		X       *int    `json:"x"`
		Y       *int    `json:"y"`
		ScrollX *int    `json:"scroll_x"`
		ScrollY *int    `json:"scroll_y"`
		Text    *string `json:"text"`
		Path    []struct {
			X *int `json:"x"`
			Y *int `json:"y"`
		} `json:"path"`
	}
	if json.Unmarshal(raw, &wire) != nil {
		return ComputerAction{}, ErrComputerInterrupted
	}
	action := wire.ComputerAction
	switch action.Type {
	case "click", "double_click", "move", "scroll":
		if wire.X == nil || wire.Y == nil || !tool.point(ComputerPoint{X: *wire.X, Y: *wire.Y}) {
			return ComputerAction{}, ErrComputerInterrupted
		}
		action.X, action.Y = *wire.X, *wire.Y
		if action.Type == "click" && action.Button != "left" && action.Button != "right" && action.Button != "wheel" && action.Button != "back" && action.Button != "forward" {
			return ComputerAction{}, ErrComputerInterrupted
		}
		if action.Type == "scroll" {
			if wire.ScrollX == nil || wire.ScrollY == nil || *wire.ScrollX < -4000 || *wire.ScrollX > 4000 ||
				*wire.ScrollY < -4000 || *wire.ScrollY > 4000 {
				return ComputerAction{}, ErrComputerInterrupted
			}
			action.ScrollX, action.ScrollY = *wire.ScrollX, *wire.ScrollY
		}
	case "drag":
		if len(wire.Path) < 2 || len(wire.Path) > 50 {
			return ComputerAction{}, ErrComputerInterrupted
		}
		for _, point := range wire.Path {
			if point.X == nil || point.Y == nil || !tool.point(ComputerPoint{X: *point.X, Y: *point.Y}) {
				return ComputerAction{}, ErrComputerInterrupted
			}
			action.Path = append(action.Path, ComputerPoint{X: *point.X, Y: *point.Y})
		}
	case "keypress":
		if len(action.Keys) == 0 || len(action.Keys) > 4 {
			return ComputerAction{}, ErrComputerInterrupted
		}
		for _, key := range action.Keys {
			if len(key) == 0 || len(key) > 24 {
				return ComputerAction{}, ErrComputerInterrupted
			}
		}
	case "type":
		if wire.Text == nil || utf16Length(*wire.Text) > 4000 {
			return ComputerAction{}, ErrComputerInterrupted
		}
		action.Text = *wire.Text
	case "screenshot", "wait":
	default:
		return ComputerAction{}, ErrComputerInterrupted
	}
	return action, nil
}

// capture verifies the raster format and original dimensions before provider continuation.
func (run *computerRun) capture(ctx context.Context) ([]byte, error) {
	picture, err := run.tool.Driver.Screenshot(ctx)
	if err != nil || len(picture) == 0 || len(picture) > min(run.bytesLeft, maxComputerScreenshotBytes) {
		return nil, ErrComputerInterrupted
	}
	config, err := png.DecodeConfig(bytes.NewReader(picture))
	if err != nil || config.Width != run.tool.Width || config.Height != run.tool.Height {
		return nil, ErrComputerInterrupted
	}
	run.observed = true
	return picture, nil
}

// execute enforces review and ordering, then returns a transient viewport screenshot and a small receipt.
func (run *computerRun) execute(ctx context.Context, call ToolCall) (Message, error) {
	actions, checks, err := run.decode(call)
	if err != nil {
		return Message{}, err
	}
	if len(checks) != 0 && (run.tool.Approve == nil || run.tool.Approve(ctx, checks) != nil) {
		return Message{}, ErrComputerInterrupted
	}
	run.actionsLeft -= len(actions)
	var picture []byte
	for _, action := range actions {
		if ctx.Err() != nil {
			return Message{}, ctx.Err()
		}
		if action.Type == "screenshot" {
			picture, err = run.capture(ctx)
		} else {
			picture = nil
			err = run.tool.Driver.Act(ctx, action)
		}
		if err != nil {
			return Message{}, ErrComputerInterrupted
		}
	}
	if picture == nil {
		picture, err = run.capture(ctx)
		if err != nil {
			return Message{}, err
		}
	}
	run.bytesLeft -= len(picture)
	receipt, _ := json.Marshal(map[string]int{"actions": len(actions), "width": run.tool.Width, "height": run.tool.Height})
	return Message{Role: "tool", ToolCallID: call.ID, Text: string(receipt),
		computer: &computerOutput{bytes: picture, checks: checks}}, nil
}

// wire supplies the screenshot only to the active Responses request.
func (screenshot *computerOutput) wire(callID string) any {
	item := map[string]any{"type": "computer_call_output", "call_id": callID,
		"output": map[string]string{"type": "computer_screenshot", "image_url": "data:image/png;base64," + base64.StdEncoding.EncodeToString(screenshot.bytes)}}
	if len(screenshot.checks) != 0 {
		item["acknowledged_safety_checks"] = screenshot.checks
	}
	return item
}

// withoutComputerInput removes provider action arguments from durable history and progress events.
func (call ToolCall) withoutComputerInput() ToolCall {
	if call.Computer {
		call.Argument = json.RawMessage(`{}`)
	}
	return call
}

// withoutComputerInput keeps a start receipt while retaining native provider data only in the live turn.
func (message Message) withoutComputerInput() Message {
	if slices.ContainsFunc(message.Calls, isComputerCall) {
		message.Calls = slices.Clone(message.Calls)
		for index, call := range message.Calls {
			message.Calls[index] = call.withoutComputerInput()
		}
		message.responses = nil
		message.hostedContinuation = nil
	}
	return message
}

// isComputerCall distinguishes callbacks that belong to the live browser from ordinary tools.
func isComputerCall(call ToolCall) bool { return call.Computer }

// computerResponseItem omits an empty review list from stateless provider input.
func computerResponseItem(raw json.RawMessage) json.RawMessage {
	var item map[string]json.RawMessage
	if json.Unmarshal(raw, &item) != nil {
		return raw
	}
	checks, present := item["pending_safety_checks"]
	var values []json.RawMessage
	if !present || json.Unmarshal(checks, &values) != nil || len(values) != 0 {
		return raw
	}
	delete(item, "pending_safety_checks")
	clean, _ := json.Marshal(item)
	return clean
}
