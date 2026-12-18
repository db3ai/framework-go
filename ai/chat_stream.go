package ai

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
)

type chatChunk struct {
	Choices []struct {
		Index int `json:"index"`
		Delta struct {
			Role  string `json:"role"`
			Text  string `json:"content"`
			Calls []struct {
				Index *int `json:"index"`
				chatCall
			} `json:"tool_calls"`
		} `json:"delta"`
		Finish string `json:"finish_reason"`
	} `json:"choices"`
	Error json.RawMessage `json:"error"`
	Usage json.RawMessage `json:"usage"`
	Model json.RawMessage `json:"model"`
	Tier  json.RawMessage `json:"service_tier"`
}

type chatStream struct {
	text          strings.Builder
	calls         map[int]*chatStreamCall
	argumentBytes int
	metadata      chatCompletion
	finished      bool
}

// chatStreamCall retains bounded argument deltas without repeatedly copying the accumulated text.
type chatStreamCall struct {
	id, name, kind string
	arguments      strings.Builder
}

// CompleteStream streams Chat Completions text deltas and assembles complete tool calls and usage.
// A compatible provider that returns JSON can also complete the run in one response.
func (provider *ChatProvider) CompleteStream(ctx context.Context, request Request, emit func(string) error) (Message, error) {
	if request.needsResponses() {
		return provider.completeResponses(ctx, request, emit)
	}
	response, err := provider.open(ctx, request, true)
	if err != nil {
		return Message{}, err
	}
	defer response.Body.Close()
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if response.StatusCode != http.StatusOK || mediaType != "text/event-stream" {
		message, failure := provider.readCompletion(response, request)
		if failure == nil && message.Text != "" {
			failure = emit(message.Text)
		}
		return message, failure
	}
	stream := chatStream{calls: make(map[int]*chatStreamCall), argumentBytes: max(defaultToolArgumentBytes, request.toolArgumentBytes)}
	err = readChatEvents(response.Body, request.responseLimit(), func(event string) error { return stream.accept(event, emit) })
	message := Message{Usage: provider.usage(stream.metadata, request.Model)}
	if err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return message, err
	}
	if !stream.finished {
		return message, errors.New("AI provider stream did not finish its response")
	}
	message.Role = "assistant"
	message.Text = stream.text.String()
	for index := range len(stream.calls) {
		call := stream.calls[index]
		if call == nil || call.id == "" || call.name == "" || call.kind != "function" {
			return message, errors.New("AI provider returned an incomplete tool call")
		}
		message.Calls = append(message.Calls, ToolCall{ID: call.id, Name: call.name, Argument: json.RawMessage(call.arguments.String())})
	}
	return message, nil
}

// readChatEvents reads size-bounded SSE frames and requires the provider's terminal sentinel.
func readChatEvents(body io.Reader, limit providerResponseLimit, accept func(string) error) error {
	return readProviderEvents(body, limit, func(data string) (bool, error) {
		if strings.TrimSpace(data) == "[DONE]" {
			return true, nil
		}
		return false, accept(data)
	})
}

// readProviderEvents delivers complete bounded SSE frames until the adapter confirms its terminal event.
func readProviderEvents(body io.Reader, limit providerResponseLimit, accept func(string) (bool, error)) error {
	reader := &io.LimitedReader{R: body, N: limit.body + 1}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 4096), limit.frame)
	var event strings.Builder
	started := false
	budget, _ := body.(*budgetedProviderBody)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" && event.Len() > 0 {
			data := event.String()
			event.Reset()
			if budget != nil && reader.N > 0 {
				budget.observeEvent(data)
			}
			complete, err := accept(data)
			if err != nil {
				return err
			}
			started = true
			if complete && reader.N > 0 {
				return nil
			}
		}
		if data, ok := strings.CutPrefix(line, "data:"); ok {
			if event.Len()+len(data)+1 > limit.frame {
				return errors.New("AI provider stream frame exceeded its limit")
			}
			if event.Len() != 0 {
				event.WriteByte('\n')
			}
			event.WriteString(strings.TrimPrefix(data, " "))
		}
	}
	var inactivity *ProviderInactivityError
	if errors.As(scanner.Err(), &inactivity) {
		return providerTimeoutAfterOutput(inactivity, started)
	}
	return errors.New("AI provider stream ended without a bounded completion")
}

// accept validates each provider chunk before streaming its text or retaining tool fragments.
func (stream *chatStream) accept(data string, emit func(string) error) error {
	var chunk chatChunk
	if err := json.Unmarshal([]byte(data), &chunk); err != nil {
		return errors.New("AI provider returned an invalid stream event")
	}
	hasError := len(chunk.Error) != 0 && string(chunk.Error) != "null"
	if len(chunk.Usage) != 0 && string(chunk.Usage) != "null" {
		stream.metadata.Usage = chunk.Usage
	}
	if len(chunk.Model) != 0 {
		stream.metadata.Model = chunk.Model
	}
	if len(chunk.Tier) != 0 {
		stream.metadata.Tier = chunk.Tier
	}
	if hasError {
		if contextLimitFailure(chunk.Error) {
			return ErrContextLimitExceeded
		}
		return providerWireFailure(http.StatusOK, nil, chunk.Error)
	}
	for _, choice := range chunk.Choices {
		if choice.Index != 0 {
			continue
		}
		if stream.finished || choice.Delta.Role != "" && choice.Delta.Role != "assistant" {
			return errors.New("AI provider returned unexpected assistant data")
		}
		if choice.Delta.Text != "" {
			stream.text.WriteString(choice.Delta.Text)
			if err := emit(choice.Delta.Text); err != nil {
				return err
			}
		}
		for _, call := range choice.Delta.Calls {
			if call.Index == nil || *call.Index < 0 || *call.Index >= 8 {
				return errors.New("AI provider tool index exceeded its limit")
			}
			if err := stream.addTool(*call.Index, call.chatCall); err != nil {
				return err
			}
		}
		switch choice.Finish {
		case "":
		case "stop", "tool_calls":
			if (choice.Finish == "tool_calls") != (len(stream.calls) > 0) {
				return errors.New("AI provider finished with inconsistent tool calls")
			}
			stream.finished = true
		default:
			return errors.New("AI provider stopped without a complete answer")
		}
	}
	return nil
}

// addTool retains bounded fragments for one model-selected function call.
func (stream *chatStream) addTool(index int, next chatCall) error {
	call := stream.calls[index]
	if call == nil {
		call = &chatStreamCall{}
		stream.calls[index] = call
	}
	if next.Type != "" && next.Type != "function" {
		return errors.New("AI provider returned an unsupported tool type")
	}
	if next.Type != "" {
		call.kind = next.Type
	}
	if len(call.id)+len(next.ID) > 256 || len(call.name)+len(next.Function.Name) > 64 ||
		call.arguments.Len()+len(next.Function.Arguments) > stream.argumentBytes {
		return errors.New("AI provider tool data exceeded its limit")
	}
	call.id += next.ID
	call.name += next.Function.Name
	call.arguments.WriteString(next.Function.Arguments)
	return nil
}
