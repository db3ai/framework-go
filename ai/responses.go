package ai

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/db3ai/framework-go/media"
)

// needsResponses selects the same account's Responses endpoint for native context or document input.
func (request Request) needsResponses() bool {
	return request.WebSearch != nil || request.FileSearch != nil || request.ImageGeneration != nil || request.Computer != nil || request.CompactAfterTokens != 0 || request.requiresOriginatingAccount() ||
		request.hasHostedContinuation() || request.needsCodingResponses()
}

// usesResponsesContext identifies requests that need the provider's opaque context items.
func (request Request) usesResponsesContext() bool {
	return request.CompactAfterTokens != 0 || len(request.checkpoint) != 0
}

// hasHostedContinuation keeps a resumed tool batch on the Responses endpoint even when new search has been turned off.
func (request Request) hasHostedContinuation() bool {
	for _, message := range request.Messages {
		if message.hostedContinuation != nil {
			return true
		}
	}
	return false
}

// requiresOriginatingAccount fences documents and opaque saved context independently of optional compaction.
func (request Request) requiresOriginatingAccount() bool {
	if len(request.checkpoint) != 0 {
		return true
	}
	for _, message := range request.Messages {
		if len(message.Documents) != 0 {
			return true
		}
	}
	return false
}

// validateResponsesFiles applies the aggregate limit before the first remote file upload.
func validateResponsesFiles(messages []Message) error {
	var count, imageBytes int
	var documentBytes int64
	for _, message := range messages {
		if err := validateInputParts(message, &count, &imageBytes); err != nil {
			return err
		}
		if image := message.toolImage; image != nil {
			count++
			imageBytes += len(image.Bytes)
			if message.Role != "tool" || message.ToolCallID == "" || count > MaxUserFiles ||
				!image.valid() || imageBytes > maxModelImageInputBytes {
				return ErrUserFiles
			}
		}
		if len(message.Images)+len(message.Documents) == 0 {
			continue
		}
		count += len(message.Images) + len(message.Documents)
		if message.Role != "user" || count > MaxUserFiles {
			return ErrUserFiles
		}
		for _, image := range message.Images {
			imageBytes += len(image.Bytes)
			if !image.valid() || imageBytes > maxModelImageInputBytes {
				return ErrUserFiles
			}
		}
		for _, document := range message.Documents {
			if !document.valid() || document.Size > maxDocumentInputBytes-documentBytes {
				return ErrUserFiles
			}
			documentBytes += document.Size
			for _, pic := range document.pictures {
				count++
				imageBytes += len(pic.Image.Bytes)
				if count > MaxUserFiles || !pic.Image.valid() || imageBytes > maxModelImageInputBytes {
					return ErrUserFiles
				}
			}
		}
	}
	return nil
}

// responsesBody builds the same provider JSON for a live call and a fresh request preview.
func (provider *ChatProvider) responsesBody(ctx context.Context, request Request, streaming bool) (map[string]any, error) {
	if request.needsCodingResponses() && provider.name != "openai" {
		return nil, errors.New("native coding tools require an OpenAI Responses connection")
	}
	for _, message := range request.Messages {
		if saved := message.hostedContinuation; saved != nil && !saved.accepts(provider, request.Model) {
			return nil, ErrHostedContinuationUnavailable
		}
	}
	if request.WebSearch != nil {
		if err := request.WebSearch.validate(); err != nil {
			return nil, err
		}
	}
	if request.FileSearch != nil {
		if provider.name != "openai" {
			return nil, errors.New("AI hosted file search requires the configured OpenAI account")
		}
		if err := request.FileSearch.Validate(); err != nil {
			return nil, err
		}
	}
	if request.ImageGeneration != nil {
		if provider.name != "openai" {
			return nil, errors.New("hosted image generation requires the configured OpenAI account")
		}
		if err := request.ImageGeneration.Validate(); err != nil {
			return nil, err
		}
	}
	if request.Computer != nil && !request.Computer.valid() {
		return nil, errors.New("native computer use requires a bounded viewport")
	}
	if err := validateResponsesFiles(request.Messages); err != nil {
		return nil, err
	}
	body := map[string]any{"model": request.Model, "store": false, "stream": streaming}
	if schema := request.OutputSchema; schema != nil {
		body["text"] = schema.responsesFormat()
	}
	if request.MaxOutputTokens != 0 {
		body["max_output_tokens"] = request.MaxOutputTokens
	}
	messages := request.Messages
	var include []string
	if request.usesResponsesContext() {
		include = append(include, "reasoning.encrypted_content")
		if !request.keepLeadingSystem && len(messages) > 0 && messages[0].Role == "system" {
			body["instructions"] = messages[0].Text
			messages = messages[1:]
		}
	}
	if request.CompactAfterTokens != 0 {
		body["context_management"] = []map[string]any{{"type": "compaction", "compact_threshold": request.CompactAfterTokens}}
	}
	input, err := provider.responsesInput(ctx, messages, request.checkpoint, hasAttachedRowsTool(request.Tools), request.hostedImageLoader)
	if err != nil {
		return nil, err
	}
	body["input"] = input
	if request.ReasoningEffort != "" {
		body["reasoning"] = map[string]string{"effort": request.ReasoningEffort}
	}
	if len(request.Tools) != 0 || request.hostedToolLimit() != 0 || request.Computer != nil {
		type function struct {
			Type string `json:"type"`
			ToolDefinition
		}
		tools := make([]any, 0, len(request.Tools)+2)
		for _, tool := range request.Tools {
			switch {
			case request.applyPatch && tool.Name == patchToolName:
				tools = append(tools, map[string]string{"type": patchToolName})
			case request.shell && tool.Name == shellToolName:
				tools = append(tools, map[string]any{"type": shellToolName, "environment": map[string]string{"type": "local"}})
			default:
				tools = append(tools, function{Type: "function", ToolDefinition: tool})
			}
		}
		if search := request.WebSearch; search != nil {
			size := search.ContextSize
			if size == "" {
				size = "medium"
			}
			tools = append(tools, map[string]string{"type": "web_search", "search_context_size": size})
			include = append(include, "web_search_call.action.sources")
		}
		if search := request.FileSearch; search != nil {
			tools = append(tools, search.tool())
			if search.IncludeSearchResults {
				include = append(include, "file_search_call.results")
			}
		}
		if image := request.ImageGeneration; image != nil {
			tools = append(tools, image.tool())
		}
		if computer := request.Computer; computer != nil {
			tools = append(tools, computer.wire())
		}
		if limit := request.hostedToolLimit(); limit != 0 {
			body["max_tool_calls"] = limit
		}
		body["tools"] = tools
	}
	if len(include) > 0 {
		body["include"] = include
	}
	return body, nil
}

// completeResponses sends documents and compaction items to the Responses endpoint on the corresponding account.
func (provider *ChatProvider) completeResponses(ctx context.Context, request Request, emit func(string) error) (Message, error) {
	streaming := emit != nil || request.onCompacting != nil
	body, err := provider.responsesBody(ctx, request, streaming)
	if err != nil {
		return Message{}, err
	}
	response, err := provider.postJSON(ctx, "responses", request.Model, providerTextTokens(request), body, streaming)
	if err != nil {
		return Message{}, err
	}
	defer response.Body.Close()
	contentType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	var reply Message
	if streaming && response.StatusCode == http.StatusOK && contentType == "text/event-stream" {
		reply, err = provider.readResponsesStream(ctx, response.Body, request, emit)
	} else {
		reply, err = provider.readResponsesJSON(response, request.Model, "", emit, false, request.responseLimit().body)
	}
	limit := int(request.hostedToolLimit())
	if err == nil {
		for _, call := range reply.Calls {
			if call.Computer && request.Computer == nil {
				return Message{Usage: reply.Usage}, ErrComputerInterrupted
			}
			if call.ApplyPatch && !request.applyPatch {
				return Message{Usage: reply.Usage}, errors.New("AI provider returned an unregistered file edit")
			}
			if call.Shell && !request.shell {
				return Message{Usage: reply.Usage}, errors.New("AI provider returned an unregistered shell action")
			}
		}
	}
	if err == nil && (len(reply.HostedSearches)+len(reply.HostedFileSearches)+len(reply.HostedImages) > limit ||
		len(reply.HostedSearches) != 0 && request.WebSearch == nil ||
		len(reply.HostedFileSearches) != 0 && request.FileSearch == nil ||
		len(reply.HostedImages) != 0 && request.ImageGeneration == nil) {
		return Message{Usage: reply.Usage}, errors.New("AI provider exceeded its hosted tool allowance")
	}
	if err == nil && request.ImageGeneration != nil && request.ImageGeneration.OutputFormat != "" {
		for _, image := range reply.HostedImages {
			if image.Status == "completed" && image.OutputFormat != request.ImageGeneration.OutputFormat {
				return Message{Usage: reply.Usage}, ErrHostedImageRetention
			}
		}
	}
	if err == nil && request.compactImages {
		for index, raw := range reply.responses {
			var item struct{ Type, ID string }
			if json.Unmarshal(raw, &item) != nil || item.Type != hostedImageName {
				continue
			}
			for _, image := range reply.HostedImages {
				if image.ID == item.ID {
					reply.responses[index] = imageResponseItem(image, nil)
					break
				}
			}
		}
	}
	if !request.usesResponsesContext() && limit == 0 && len(reply.compaction) == 0 && request.Computer == nil {
		reply.responses = nil
	} else if err == nil {
		var bytes int
		for _, item := range reply.responses {
			bytes += len(item)
		}
		if bytes > conversationHistoryBytes {
			return Message{Usage: reply.Usage}, errors.New("AI provider's model continuation exceeds its byte limit")
		}
		if len(reply.Calls) != 0 && reply.hasHostedTools() {
			account, model := compactionTarget(provider, request.Model)
			reply.hostedContinuation = &hostedContinuation{
				Provider: provider.name, Account: account, Model: model, Responses: reply.responses,
			}
		}
	}
	return reply, err
}

// responsesInput preserves prior user, assistant and tool turns while substituting transient file parts.
func (provider *ChatProvider) responsesInput(ctx context.Context, messages []Message, checkpoint json.RawMessage, readRows bool, load HostedImageLoader) ([]any, error) {
	input := make([]any, 0, len(messages)+1)
	if len(checkpoint) != 0 {
		input = append(input, checkpoint)
	}
	receipts := map[string]string{}
	codingCalls := make(map[string]ToolCall)
	imageReplayBytes := maxHostedImageReplayBytes
	for _, message := range messages {
		for _, call := range message.Calls {
			if call.ApplyPatch || call.Shell {
				codingCalls[call.ID] = call
			}
		}
		if len(message.responses) != 0 {
			replayed, err := replayImageItems(ctx, message, load, &imageReplayBytes)
			if err != nil {
				return nil, err
			}
			for _, item := range replayed {
				input = append(input, item)
			}
			continue
		}
		switch message.Role {
		case "tool":
			if message.computer != nil {
				input = append(input, message.computer.wire(message.ToolCallID))
				continue
			}
			call := codingCalls[message.ToolCallID]
			if call.ApplyPatch {
				input = append(input, patchOutputWire(message.ToolCallID, message.Text))
				continue
			}
			if call.Shell {
				input = append(input, shellOutputWire(message.ToolCallID, message.Text))
				continue
			}
			var output any = message.Text
			if image := message.toolImage; image != nil {
				output = []map[string]string{
					{"type": "input_text", "text": message.Text},
					{"type": "input_image", "image_url": modelImageURL(*image), "detail": "high"},
				}
			}
			input = append(input, map[string]any{"type": "function_call_output", "call_id": message.ToolCallID, "output": output})
		case "user":
			content, err := provider.responsesUserContent(ctx, message, receipts, readRows)
			if err != nil {
				return nil, err
			}
			input = append(input, map[string]any{"role": "user", "content": content})
		default:
			if len(message.Calls) == 0 || message.Text != "" {
				input = append(input, map[string]any{"role": message.Role, "content": message.Text})
			}
			for _, call := range message.Calls {
				switch {
				case call.ApplyPatch:
					input = append(input, map[string]any{"type": "apply_patch_call", "call_id": call.ID, "status": "completed", "operation": call.Argument})
				case call.Shell:
					input = append(input, shellCallWire(call))
				default:
					input = append(input, map[string]any{"type": "function_call", "call_id": call.ID, "name": call.Name, "arguments": string(call.Argument)})
				}
			}
		}
	}
	return input, nil
}

// responsesUserContent uploads each authorized document at most once in this request and preserves a readable missing-file notice.
func (provider *ChatProvider) responsesUserContent(ctx context.Context, message Message, receipts map[string]string, readRows bool) (any, error) {
	if len(message.Parts) != 0 {
		parts := make([]map[string]string, 0, len(message.Parts))
		for _, part := range message.Parts {
			if part.Image == nil {
				parts = append(parts, map[string]string{"type": "input_text", "text": part.Text})
			} else {
				parts = append(parts, map[string]string{"type": "input_image", "image_url": modelImageURL(*part.Image), "detail": part.imageDetail()})
			}
		}
		return parts, nil
	}
	if len(message.Images)+len(message.Documents) == 0 {
		return message.Text, nil
	}
	parts := []map[string]string{{"type": "input_text", "text": message.Text}}
	// Appends ready rasters before the next document in the stored file order.
	appendImages := func(images []ModelImage) {
		for _, image := range images {
			parts = append(parts, map[string]string{"type": "input_image", "image_url": modelImageURL(image), "detail": "auto"})
		}
	}
	imageIndex := 0
	for _, document := range message.Documents {
		before := len(message.Images)
		if document.precedingImages != nil {
			before = min(max(*document.precedingImages, imageIndex), before)
		}
		appendImages(message.Images[imageIndex:before])
		imageIndex = before
		providerID, checked := receipts[document.FileID]
		if !checked {
			id, err := document.Resolve(ctx, provider.fileAccount(), func(reader io.Reader) (string, error) {
				return provider.uploadDocument(ctx, document, reader)
			})
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err == nil && validProviderFileID(id) {
				providerID = id
			}
			receipts[document.FileID] = providerID
		}
		if providerID == "" {
			parts = append(parts, map[string]string{"type": "input_text", "text": "(An attached file, " + document.Name + ", can no longer be shown.)"})
			continue
		}
		label := "Attached file " + document.Name + " (id " + document.FileID + ")."
		if readRows && media.IsSpreadsheet(document.MediaType) {
			label += " Call read_attached_rows with this id to read any of its rows."
		}
		parts = append(parts,
			map[string]string{"type": "input_text", "text": label},
			map[string]string{"type": "input_file", "file_id": providerID},
		)
		for _, picture := range document.pictures {
			parts = append(parts, map[string]string{"type": "input_text", "text": "Document picture. Before: " + picture.Before + "\nAlt: " + picture.Alt + "\nAfter: " + picture.After})
			appendImages([]ModelImage{picture.Image})
		}
	}
	appendImages(message.Images[imageIndex:])
	return parts, nil
}

type responsesCompletion struct {
	Status string `json:"status"`
	Model  json.RawMessage
	Usage  json.RawMessage
	Tier   json.RawMessage `json:"service_tier"`
	Output []json.RawMessage
	Error  json.RawMessage `json:"error"`
}

// responsesMessage normalizes a confirmed response and carries usage even when output cannot settle the turn.
func (provider *ChatProvider) responsesMessage(response responsesCompletion, model, requestedTier string) (Message, error) {
	usage := provider.modelUsage(response.Usage, response.Model, response.Tier, model, requestedTier, responsesUsage)
	calls, fileCalls, usage, hostedError := provider.hostedOutput(response.Output, usage)
	message := Message{Usage: usage}
	if contextLimitFailure(response.Error) {
		return message, ErrContextLimitExceeded
	}
	if len(response.Error) != 0 && string(response.Error) != "null" {
		return message, providerWireFailure(http.StatusOK, nil, response.Error)
	}
	if response.Status != "completed" {
		return message, errors.New("AI provider did not complete the document request")
	}
	if hostedError != nil {
		return message, hostedError
	}
	message.HostedSearches = calls
	message.HostedFileSearches = fileCalls
	message.Role = "assistant"
	var text strings.Builder
	var textUnits int
	pendingSearches := make(map[string]string, len(calls)+len(fileCalls))
	for _, call := range calls {
		pendingSearches[call.ID] = call.Status
	}
	for _, call := range fileCalls {
		pendingSearches[call.ID] = call.Status
	}
	imageIDs := make(map[string]bool)
	for _, raw := range response.Output {
		var item struct {
			Type, ID, Status, Role, Name, Arguments string
			CallID                                  string `json:"call_id"`
			Operation                               json.RawMessage
			Action                                  json.RawMessage
			Content                                 []struct {
				Type, Text  string
				Annotations []json.RawMessage
			}
		}
		if err := json.Unmarshal(raw, &item); err != nil {
			return message, errors.New("AI provider returned an invalid Responses output item")
		}
		switch item.Type {
		case "message", "function_call", "apply_patch_call", "shell_call", "reasoning", "configuration_update":
			message.responses = append(message.responses, raw)
		case "computer_call":
			message.responses = append(message.responses, computerResponseItem(raw))
		case webSearchName, fileSearchName:
			if status, found := pendingSearches[item.ID]; found && item.Status == status {
				message.responses = append(message.responses, raw)
				delete(pendingSearches, item.ID)
			}
		case hostedImageName:
			if imageIDs[item.ID] || (item.Status != "completed" && item.Status != "failed" && item.Status != "incomplete") {
				continue
			}
			image, err := parseHostedImage(raw, "")
			if err != nil {
				return message, errors.Join(ErrHostedImageRetention, err)
			}
			imageIDs[item.ID] = true
			message.HostedImages = append(message.HostedImages, image)
			message.responses = append(message.responses, raw)
		}
		switch item.Type {
		case "compaction":
			if !validCompaction(raw) {
				return message, errors.New("AI provider returned an invalid compaction item")
			}
			message.compaction = raw
		case "message":
			if item.Role != "assistant" {
				return message, errors.New("AI provider returned an unexpected response role")
			}
			for _, part := range item.Content {
				if part.Type == "output_text" {
					length := utf16Length(part.Text)
					citations, err := appendResponseCitations(message.Citations, part.Annotations, textUnits, length)
					if err != nil {
						return message, err
					}
					message.Citations = citations
					files, err := appendFileCitations(message.FileCitations, part.Annotations)
					if err != nil {
						return message, err
					}
					message.FileCitations = files
					text.WriteString(part.Text)
					textUnits += length
				} else if part.Type == "refusal" {
					return message, errors.New("AI provider refused the document request")
				}
			}
		case "function_call":
			if item.CallID == "" || item.Name == "" || !json.Valid([]byte(item.Arguments)) {
				return message, errors.New("AI provider returned an incomplete tool call")
			}
			message.Calls = append(message.Calls, ToolCall{ID: item.CallID, Name: item.Name, Argument: json.RawMessage(item.Arguments)})
		case "apply_patch_call":
			if item.Status != "completed" || item.CallID == "" || !object(item.Operation) {
				return message, errors.New("AI provider returned an incomplete file edit")
			}
			message.Calls = append(message.Calls, ToolCall{ID: item.CallID, Name: patchToolName, Argument: item.Operation, ApplyPatch: true})
		case "shell_call":
			call, err := readShellCall(item.CallID, item.Status, item.Action)
			if err != nil {
				return message, err
			}
			message.Calls = append(message.Calls, call)
		case "computer_call":
			if item.Status != "completed" || item.CallID == "" {
				return message, ErrComputerInterrupted
			}
			message.Calls = append(message.Calls, ToolCall{ID: item.CallID, Name: computerToolName, Argument: raw, Computer: true})
		}
	}
	message.Text = text.String()
	if message.Text == "" && len(message.Calls) == 0 && !hasCompletedHostedImage(message.HostedImages) {
		return message, errors.New("AI provider returned no assistant output")
	}
	return message, nil
}

// readResponsesJSON bounds a complete provider response and exposes only a safe HTTP failure.
func (provider *ChatProvider) readResponsesJSON(response *http.Response, model, requestedTier string, emit func(string) error, statusOptional bool, limit int64) (Message, error) {
	raw, err := readProviderJSON(response, limit)
	if err != nil {
		return Message{}, err
	}
	var data responsesCompletion
	invalid := json.Unmarshal(raw, &data)
	if response.StatusCode != http.StatusOK {
		usage := provider.modelUsage(data.Usage, data.Model, data.Tier, model, requestedTier, responsesUsage)
		_, _, usage, _ = provider.hostedOutput(data.Output, usage)
		message := Message{Usage: usage}
		if invalid == nil && contextLimitFailure(data.Error) {
			return message, ErrContextLimitExceeded
		}
		return message, generationHTTPError(response, data.Error)
	}
	if invalid != nil {
		return Message{}, errors.New("AI provider returned invalid Responses JSON")
	}
	if statusOptional && data.Status == "" {
		data.Status = "completed"
	}
	message, err := provider.responsesMessage(data, model, requestedTier)
	if err == nil && emit != nil && message.Text != "" {
		err = emit(message.Text)
	}
	return message, err
}

// readResponsesStream emits text deltas and requires a complete final response before committing tools or usage.
func (provider *ChatProvider) readResponsesStream(ctx context.Context, body io.Reader, request Request, emit func(string) error) (Message, error) {
	var message Message
	var observed strings.Builder
	compacting := false
	err := readProviderEvents(body, request.responseLimit(), func(data string) (bool, error) {
		var event struct {
			Type, Delta string
			Item        struct{ Type string }
			Response    responsesCompletion
			Error       json.RawMessage
		}
		if json.Unmarshal([]byte(data), &event) != nil {
			return false, errors.New("AI provider returned an invalid Responses event")
		}
		switch event.Type {
		case "response.output_item.added":
			if !compacting && event.Item.Type == "compaction" && request.onCompacting != nil {
				compacting = true
				return false, request.onCompacting()
			}
			return false, nil
		case "response.output_text.delta":
			observed.WriteString(event.Delta)
			if emit != nil {
				return false, emit(event.Delta)
			}
			return false, nil
		case "response.completed", "response.failed", "response.incomplete":
			var err error
			message, err = provider.responsesMessage(event.Response, request.Model, "")
			if err == nil && emit != nil && observed.Len() == 0 && message.Text != "" {
				err = emit(message.Text)
			} else if err == nil && observed.Len() != 0 && observed.String() != message.Text {
				err = errors.New("AI provider's final response differs from its streamed text")
			}
			return err == nil, err
		case "error":
			if contextLimitFailure(event.Error) || contextLimitFailure(json.RawMessage(data)) {
				return false, ErrContextLimitExceeded
			}
			return false, errors.New("AI provider rejected the document request stream")
		default:
			return false, nil
		}
	})
	if err != nil && ctx.Err() != nil {
		err = ctx.Err()
	}
	return message, err
}
