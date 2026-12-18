package ai

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/db3ai/framework-go/billing"
)

// AgentStreamEvent is one NDJSON-compatible event from a durable agent turn.
type AgentStreamEvent map[string]any

// StreamingProvider forwards text as the model produces it and returns its full message and usage.
type StreamingProvider interface {
	Provider
	CompleteStream(context.Context, Request, func(string) error) (Message, error)
}

type agentStream struct {
	emit    func(AgentStreamEvent) error
	observe func(string, AgentStreamEvent)
	usage   streamUsage
	turn    conversationTurn
}

// Stream runs the ordinary durable conversation and synchronously publishes its activity.
// A failed sink interrupts model work. Completion is published after the turn commits.
func (store *ConversationStore) Stream(ctx context.Context, agent Agent, scope ConversationScope, conversationID, prompt string, emit func(AgentStreamEvent) error) (ConversationResult, error) {
	stream := &agentStream{emit: emit}
	result, err := store.run(ctx, agent, scope, conversationID, prompt, stream)
	if err != nil {
		code, message := streamError(err)
		return result, errors.Join(err, stream.send(AgentRunError(result, code, message)))
	}
	if err := stream.message(result.RequestID+":assistant", "assistant", result.Text, result.Citations, result.FileCitations); err != nil {
		return result, err
	}
	var creditCost any
	if result.CreditCost != nil {
		creditCost = *result.CreditCost
	}
	return result, stream.send(AgentStreamEvent{
		"type": "run.completed", "conversationId": result.ConversationID, "aiRequestId": result.RequestID,
		"traceId": result.RequestID, "usage": stream.usage, "creditCost": creditCost, "finalOutput": result.Text,
	})
}

// AgentRunError encodes a terminal error with any durable identities already admitted.
func AgentRunError(result ConversationResult, code, message string) AgentStreamEvent {
	var conversation, request any
	if result.ConversationID != "" {
		conversation = result.ConversationID
	}
	if result.RequestID != "" {
		request = result.RequestID
	}
	return AgentStreamEvent{
		"type": "run.error", "conversationId": conversation, "aiRequestId": request, "traceId": request,
		"error": map[string]string{"code": code, "message": message},
	}
}

// streamError exposes a stable category without provider or database diagnostics.
func streamError(err error) (string, string) {
	if errors.Is(err, ErrAgentOutputRejected) {
		return InvalidAgentOutputCode, ErrAgentOutputRejected.Error()
	}
	var inactivity *ProviderInactivityError
	switch {
	case errors.As(err, &inactivity):
		return ProviderInactivityCode, inactivity.Error()
	case errors.Is(err, billing.ErrCreditsExhausted):
		return CreditsExhaustedCode, "Not enough AI credits."
	case errors.Is(err, ErrRunCreditsExhausted):
		return RunCreditsExhaustedCode, ErrRunCreditsExhausted.Error()
	case errors.Is(err, ErrRunCreditLimit):
		return RunCreditLimitCode, ErrRunCreditLimit.Error()
	case errors.Is(err, ErrAllowanceExceeded):
		return AllowanceExceededCode, ErrAllowanceExceeded.Error()
	case errors.Is(err, ErrConversationUnavailable):
		return "conversation_unavailable", "AI conversation is unavailable."
	case errors.Is(err, ErrConversationBusy):
		return "conversation_busy", "The conversation already has an active run."
	case errors.Is(err, context.Canceled), errors.Is(err, ErrConversationStopped), errors.Is(err, ErrConversationLeaseLost):
		return "agent_cancelled", "The agent run was stopped."
	case errors.Is(err, context.DeadlineExceeded):
		return "agent_timeout", "The agent run timed out."
	case errors.Is(err, ErrContextLimitExceeded):
		return ContextLimitExceededCode, "The agent could not complete this run."
	case errors.Is(err, ErrHostedContinuationUnavailable):
		return "provider_continuation_unavailable", err.Error()
	default:
		return "agent_run_failed", "The agent could not complete the request."
	}
}

// send delivers one event in order, applying backpressure to the current run.
func (stream *agentStream) send(event AgentStreamEvent) error {
	return stream.sendItem("", event)
}

// sendItem gives browser observers the same item identity that the store will retain.
func (stream *agentStream) sendItem(itemID string, event AgentStreamEvent) error {
	if stream.observe != nil {
		stream.observe(itemID, event)
	}
	if stream.emit == nil {
		return nil
	}
	return stream.emit(event)
}

// admitted publishes the saved conversation and accepted question before the first provider call.
func (stream *agentStream) admitted(turn conversationTurn, prompt string, tools []Tool) error {
	stream.turn = turn
	definitions := make([]map[string]string, 0, len(tools))
	for _, tool := range tools {
		definitions = append(definitions, streamToolDefinition(tool))
	}
	if err := stream.send(AgentStreamEvent{
		"type": "conversation.created", "conversationId": turn.conversationID, "aiRequestId": turn.requestID,
		"traceId": turn.requestID, "toolDefinitions": definitions,
	}); err != nil {
		return err
	}
	return stream.message(turn.requestID+":user", "user", prompt, nil, nil)
}

// prompt reports the trusted instructions and selected history before the first model call.
func (stream *agentStream) prompt(request Request) error {
	messages := make([]map[string]string, 0, len(request.Messages))
	for _, item := range request.Messages {
		for _, call := range item.Calls {
			messages = append(messages, map[string]string{"role": "tool",
				"content": "Tool call: " + call.Name + "\nCall ID: " + call.ID + "\nArguments:\n" + string(call.Argument)})
		}
		if item.Role == "tool" {
			item.Text = "Tool result\nCall ID: " + item.ToolCallID + "\nOutput:\n" + item.Text
		}
		if item.Text != "" {
			messages = append(messages, map[string]string{"role": item.Role, "content": item.Text})
		}
	}
	id := stream.turn.requestID
	return stream.send(AgentStreamEvent{"type": "prompt.context", "id": id + ":prompt", "aiRequestId": id,
		"traceId": id, "userMessageId": id + ":user", "model": request.Model,
		"createdAt": time.Now().UTC().Format(time.RFC3339Nano), "messages": messages})
}

// message projects one of the turn's two text messages using the saved request identity.
func (stream *agentStream) message(id, role, text string, citations []URLCitation, files []FileCitation) error {
	event := AgentStreamEvent{"id": id, "role": role, "content": text, "createdAt": time.Now().UTC().Format(time.RFC3339Nano)}
	if role == "user" {
		event["type"] = "message.created"
	} else {
		event["type"] = "message.completed"
		event["citations"] = displayCitations(id, citations, files)
	}
	return stream.send(event)
}

// streamToolDefinition preserves the stable tool name and provides a display title.
func streamToolDefinition(tool Tool) map[string]string {
	title := tool.Title
	if title == "" {
		title = tool.Name
	}
	return map[string]string{"name": tool.Name, "description": tool.Description, "title": title}
}

// toolCalling reports a validated function call immediately before dispatch.
func (stream *agentStream) toolCalling(tool Tool, call ToolCall) error {
	return stream.send(AgentStreamEvent{
		"type": "tool.calling", "id": call.ID, "toolName": call.Name, "arguments": call.Argument,
		"toolDefinition": streamToolDefinition(tool),
	})
}

// toolFinished reports the runtime's actual tool outcome in the shared display shape.
func (stream *agentStream) toolFinished(call ToolCall, output Message, err error) error {
	event := AgentStreamEvent{"id": call.ID, "toolName": call.Name, "arguments": call.Argument}
	if call.ApplyPatch && err == nil {
		result := savedPatchResult(output.Text)
		if result.Status == "failed" {
			event["type"] = "tool.error"
			event["error"] = map[string]string{"message": result.Output}
		} else {
			event["type"] = "tool.success"
			event["result"] = result.Output
		}
		return stream.send(event)
	}
	if call.Name == codingImageToolName && err == nil {
		var receipt codingImageReceipt
		if json.Unmarshal([]byte(output.Text), &receipt) == nil && receipt.Status == "error" {
			event["type"] = "tool.error"
			event["error"] = map[string]string{"message": receipt.Message}
			return stream.send(event)
		}
	}
	if err == nil {
		event["type"] = "tool.success"
		event["result"] = output.Text
		if json.Valid([]byte(output.Text)) {
			event["result"] = json.RawMessage(output.Text)
		}
		if call.Shell {
			var shell shellResult
			if json.Unmarshal([]byte(output.Text), &shell) == nil {
				event["result"] = shell.Output
			}
		}
	} else {
		event["type"] = "tool.error"
		event["error"] = map[string]string{"message": "The tool could not complete the request."}
	}
	return stream.send(event)
}

// hostedSearch publishes the observed provider action and terminal result through the existing activity protocol.
func (stream *agentStream) hostedSearch(search HostedSearchCall) error {
	call := ToolCall{ID: search.ID, Name: webSearchName, Argument: search.Action}
	if err := stream.toolCalling(Tool{Title: "Web search", ToolDefinition: ToolDefinition{
		Name: webSearchName, Description: "Search the web through the model provider.",
	}}, call); err != nil {
		return err
	}
	if search.Status != "completed" {
		return stream.toolFinished(call, Message{}, errors.New("hosted search did not complete"))
	}
	result, err := json.Marshal(map[string]any{"status": "success", "action": search.Action})
	if err != nil {
		return err
	}
	return stream.toolFinished(call, Message{Text: string(result)}, nil)
}

// hostedFileSearch emits the provider-owned query and result as ordinary agent activity.
func (stream *agentStream) hostedFileSearch(search HostedFileSearchCall) error {
	arguments, err := json.Marshal(map[string]any{"queries": search.Queries})
	if err != nil {
		return err
	}
	call := ToolCall{ID: search.ID, Name: fileSearchName, Argument: arguments}
	if err := stream.toolCalling(Tool{Title: "File search", ToolDefinition: ToolDefinition{
		Name: fileSearchName, Description: "Search the configured reference files through the model provider.",
	}}, call); err != nil {
		return err
	}
	if search.Status != "completed" {
		return stream.toolFinished(call, Message{}, errors.New("hosted file search did not complete"))
	}
	result, err := json.Marshal(map[string]any{"status": "success", "queries": search.Queries, "results": search.Results})
	if err != nil {
		return err
	}
	return stream.toolFinished(call, Message{Text: string(result)}, nil)
}

// hostedImage projects the output's metadata and private reference into ordinary tool activity.
func (stream *agentStream) hostedImage(image HostedImageCall) error {
	call := ToolCall{ID: image.ID, Name: hostedImageName, Argument: json.RawMessage("{}")}
	if err := stream.toolCalling(Tool{Title: "Generate image", ToolDefinition: ToolDefinition{
		Name: hostedImageName, Description: "Generate an image through the model provider.",
	}}, call); err != nil {
		return err
	}
	if image.Status != "completed" {
		return stream.toolFinished(call, Message{}, errors.New("hosted image generation did not complete"))
	}
	result, err := json.Marshal(image)
	if err != nil {
		return err
	}
	return stream.toolFinished(call, Message{Text: string(result)}, nil)
}

type streamProvider struct {
	Provider
	stream  *agentStream
	itemID  string
	visible *bool
}

// Complete delegates to the selected streaming transport or reports the buffered provider's text once.
// The ordinary conversation audit wraps this adapter and records the returned provider observation.
func (provider streamProvider) Complete(ctx context.Context, request Request) (Message, error) {
	if provider.stream.emit != nil && provider.stream.usage.Requests == 0 {
		if err := provider.stream.prompt(request); err != nil {
			return Message{}, err
		}
	}
	delta := func(text string) error {
		if provider.visible != nil && text != "" && (provider.stream.emit != nil || provider.stream.observe != nil) {
			*provider.visible = true
		}
		return provider.stream.sendItem(provider.itemID, AgentStreamEvent{"type": "text.delta", "delta": text})
	}
	var result Message
	var err error
	if streaming, ok := provider.Provider.(StreamingProvider); ok {
		result, err = streaming.CompleteStream(ctx, request, delta)
	} else {
		result, err = provider.Provider.Complete(ctx, request)
		if err == nil && result.Text != "" {
			err = delta(result.Text)
		}
	}
	provider.stream.usage.observe(result.Usage)
	return result, err
}

type streamUsage struct {
	Requests         uint64  `json:"requests"`
	InputTokens      *uint64 `json:"inputTokens"`
	OutputTokens     *uint64 `json:"outputTokens"`
	TotalTokens      *uint64 `json:"totalTokens"`
	ReasoningTokens  *uint64 `json:"reasoningTokens"`
	CachedTokens     *uint64 `json:"cachedTokens"`
	CacheWriteTokens *uint64 `json:"cacheWriteTokens"`
}

// observe sums known measurements and keeps a wholly unreported dimension null.
func (usage *streamUsage) observe(observation *TokenUsage) {
	usage.Requests++
	if observation == nil {
		return
	}
	for _, dimension := range []struct {
		total **uint64
		count *uint64
	}{
		{&usage.InputTokens, observation.InputTokens}, {&usage.OutputTokens, observation.OutputTokens},
		{&usage.TotalTokens, observation.TotalTokens}, {&usage.ReasoningTokens, observation.ReasoningTokens},
		{&usage.CachedTokens, observation.CachedTokens}, {&usage.CacheWriteTokens, observation.CacheWriteTokens},
	} {
		if count := tokenValue(dimension.count); count != nil {
			value := *count
			if *dimension.total != nil {
				value = min(maxSafeTokens, value+**dimension.total)
			}
			*dimension.total = &value
		}
	}
}
