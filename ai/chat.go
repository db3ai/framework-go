package ai

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// ChatProvider uses one OpenAI-compatible account for Chat Completions,
// Responses, embeddings and image generation.
type ChatProvider struct {
	baseURL    string
	name       string
	key        string
	client     *http.Client
	inactivity time.Duration
	prices     map[string]TextPrice
	limiter    *ProviderRateLimiter
	budget     ProviderBudgetHook
	allowance  AllowanceChecker
}

// WithAllowance returns a provider that checks application spending before dispatch.
func (provider *ChatProvider) WithAllowance(allowance AllowanceChecker) *ChatProvider {
	configured := *provider
	configured.allowance = allowance
	return &configured
}

// WithProviderBudget returns a provider using the application's allowance policy at each JSON HTTP call.
func (provider *ChatProvider) WithProviderBudget(budget ProviderBudgetHook) *ChatProvider {
	configured := *provider
	configured.budget = budget
	return &configured
}

// WithRateLimiter returns a provider using SQL-backed capacity learned from its HTTP response headers.
func (provider *ChatProvider) WithRateLimiter(limiter *ProviderRateLimiter) *ChatProvider {
	configured := *provider
	configured.limiter = limiter
	return &configured
}

// NewChatProvider accepts a trusted HTTPS provider base URL. The supplied client
// can carry application-specific TLS and transport configuration.
func NewChatProvider(baseURL, key string, client *http.Client) (*ChatProvider, error) {
	if baseURL == "" {
		baseURL = "https://api.openai.com/v1"
	}
	endpoint, err := url.Parse(baseURL)
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" ||
		endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, errors.New("AI provider requires a configured HTTPS base URL")
	}
	if strings.TrimSpace(key) == "" {
		return nil, errors.New("AI provider requires a configured API key")
	}
	if client == nil {
		client = http.DefaultClient
	}
	owned := *client
	owned.CheckRedirect = refuseRedirect
	return &ChatProvider{baseURL: strings.TrimRight(endpoint.String(), "/"), name: "openai", key: key,
		client: &owned, inactivity: DefaultProviderInactivityTimeout}, nil
}

// WithTextPrices returns a provider configured with application-owned text rates by exact model name.
// It replaces built-in model estimates for text and embeddings. It does not replace a provider bill.
func (provider *ChatProvider) WithTextPrices(prices map[string]TextPrice) *ChatProvider {
	configured := *provider
	configured.prices = make(map[string]TextPrice, len(prices))
	for model, price := range prices {
		if price.CachedInput != nil {
			value := *price.CachedInput
			price.CachedInput = &value
		}
		if price.CacheWrite != nil {
			value := *price.CacheWrite
			price.CacheWrite = &value
		}
		configured.prices[model] = price
	}
	return &configured
}

// refuseRedirect prevents forwarding the request or credentials to another endpoint.
func refuseRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

type chatFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type chatCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function chatFunction `json:"function"`
}

type chatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content"`
	ToolCalls  []chatCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type chatInputMessage struct {
	Role       string     `json:"role"`
	Content    any        `json:"content"`
	ToolCalls  []chatCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
}

type chatContentPart struct {
	Type     string        `json:"type"`
	Text     string        `json:"text,omitempty"`
	ImageURL *chatImageURL `json:"image_url,omitempty"`
}

type chatImageURL struct {
	URL    string `json:"url"`
	Detail string `json:"detail"`
}

// chatContent emits ordered parts for mixed input and keeps ordinary text messages compact.
func chatContent(message Message) (any, error) {
	if len(message.Parts) != 0 {
		parts := make([]map[string]any, 0, len(message.Parts))
		for _, part := range message.Parts {
			if part.Image == nil {
				parts = append(parts, map[string]any{"type": "text", "text": part.Text})
			} else {
				parts = append(parts, map[string]any{"type": "image_url", "image_url": chatImageURL{
					URL: modelImageURL(*part.Image), Detail: part.imageDetail(),
				}})
			}
		}
		return parts, nil
	}
	if len(message.Images) == 0 {
		return message.Text, nil
	}
	if message.Role != "user" || len(message.Images) > MaxUserFiles {
		return nil, ErrUserFiles
	}
	parts := []chatContentPart{{Type: "text", Text: message.Text}}
	for _, image := range message.Images {
		if !image.valid() {
			return nil, ErrUserFiles
		}
		parts = append(parts, chatContentPart{Type: "image_url", ImageURL: &chatImageURL{
			URL: modelImageURL(image), Detail: "auto",
		}})
	}
	return parts, nil
}

// modelImageURL encodes a validated private raster only at the provider boundary.
func modelImageURL(image ModelImage) string {
	return "data:" + image.MediaType + ";base64," + base64.StdEncoding.EncodeToString(image.Bytes)
}

type chatTool struct {
	Type     string         `json:"type"`
	Function ToolDefinition `json:"function"`
}

type chatCompletion struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
	Usage json.RawMessage `json:"usage"`
	Model json.RawMessage `json:"model"`
	Tier  json.RawMessage `json:"service_tier"`
	Error json.RawMessage `json:"error"`
}

const maxChatResponseBytes = 4 << 20

type providerResponseLimit struct {
	body  int64
	frame int
}

// responseLimit keeps ordinary provider bounds and sizes larger framing from trusted registered tools.
func (request Request) responseLimit() providerResponseLimit {
	limit := providerResponseLimit{body: maxChatResponseBytes, frame: 256 << 10}
	if request.ImageGeneration != nil {
		// Large frames are allowed only for an admitted image tool's encoded output.
		limit.frame = (maxHostedImageBytes * 4 / 3) + (256 << 10)
		limit.body = maxImageResponseBytes
	}
	if request.toolArgumentBytes > defaultToolArgumentBytes {
		// Frames can escape JSON arguments and repeat them in terminal response snapshots.
		limit.frame = max(limit.frame, 2*request.toolArgumentBytes+(128<<10))
		limit.body = max(limit.body, int64(4*limit.frame))
	}
	return limit
}

// errProviderTransport marks a failed call with no confirmed response or visible output.
var errProviderTransport = errors.New("AI provider connection failed")

// open submits the same model inputs for JSON and event-stream responses.
func (provider *ChatProvider) open(ctx context.Context, request Request, stream bool) (*http.Response, error) {
	body := struct {
		Model           string             `json:"model"`
		Messages        []chatInputMessage `json:"messages"`
		Tools           []chatTool         `json:"tools,omitempty"`
		ReasoningEffort string             `json:"reasoning_effort,omitempty"`
		MaxOutputTokens uint32             `json:"max_tokens,omitempty"`
		Stream          bool               `json:"stream,omitempty"`
		StreamOptions   map[string]bool    `json:"stream_options,omitempty"`
		ResponseFormat  map[string]any     `json:"response_format,omitempty"`
	}{Model: request.Model, Messages: make([]chatInputMessage, 0, len(request.Messages)), ReasoningEffort: request.ReasoningEffort,
		MaxOutputTokens: request.MaxOutputTokens, Stream: stream}
	if stream {
		body.StreamOptions = map[string]bool{"include_usage": true}
	}
	if schema := request.OutputSchema; schema != nil {
		body.ResponseFormat = map[string]any{"type": "json_schema", "json_schema": schema.wireFormat()}
	}
	var imageCount, imageBytes int
	for _, message := range request.Messages {
		if err := validateInputParts(message, &imageCount, &imageBytes); err != nil {
			return nil, err
		}
		for _, image := range message.Images {
			imageCount++
			if imageCount > MaxUserFiles || len(image.Bytes) > maxModelImageInputBytes-imageBytes {
				return nil, ErrUserFiles
			}
			imageBytes += len(image.Bytes)
		}
		content, err := chatContent(message)
		if err != nil {
			return nil, err
		}
		source := chatInputMessage{Role: message.Role, Content: content, ToolCallID: message.ToolCallID}
		for _, call := range message.Calls {
			source.ToolCalls = append(source.ToolCalls, chatCall{
				ID: call.ID, Type: "function", Function: chatFunction{Name: call.Name, Arguments: string(call.Argument)},
			})
		}
		body.Messages = append(body.Messages, source)
	}
	for _, tool := range request.Tools {
		body.Tools = append(body.Tools, chatTool{Type: "function", Function: tool})
	}
	return provider.postJSON(ctx, "chat/completions", request.Model, providerTextTokens(request), body, stream)
}

// postJSON sends a bounded provider request with the account's existing HTTP policy.
func (provider *ChatProvider) postJSON(ctx context.Context, endpoint, model string, estimated uint64, body any, stream bool) (*http.Response, error) {
	data, err := json.Marshal(body)
	if err != nil {
		return nil, errors.New("AI request could not be serialized")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, provider.baseURL+"/"+endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, errors.New("AI request could not be prepared")
	}
	req.Header.Set("Authorization", "Bearer "+provider.key)
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	family := "responses"
	switch endpoint {
	case "embeddings":
		family = "embeddings"
	case "images/generations":
		family = "images"
	}
	if err := provider.checkAllowance(ctx, family, model, estimated); err != nil {
		return nil, err
	}
	var observation *providerRateLimitObservation
	var responseReceived bool
	if provider.limiter != nil {
		lease, err := provider.limiter.acquire(ctx, provider.name, family, model, estimated)
		if err != nil {
			return nil, err
		}
		defer func() { lease.observe(ctx, responseReceived, observation) }()
	}
	reservation, err := provider.reserveBudget(ctx, req.URL.EscapedPath(), model, data)
	if err != nil {
		return nil, err
	}
	ctx, cancel := providerBudgetContext(ctx, reservation)
	if reservation != nil {
		req = req.WithContext(ctx)
		if replacement := reservation.Request; replacement != nil {
			if !isBudgetObject(replacement) || !json.Valid(replacement) {
				cancel()
				unusedProviderHold(ctx, reservation)
				return nil, &ProviderBudgetError{cause: errors.New("budget replacement must be a JSON object")}
			}
			// Rebuild the request body so its length and replay reader match the replacement.
			updated, err := http.NewRequestWithContext(ctx, req.Method, req.URL.String(), bytes.NewReader(replacement))
			if err != nil {
				cancel()
				unusedProviderHold(ctx, reservation)
				return nil, &ProviderBudgetError{cause: err}
			}
			updated.Header = req.Header
			req = updated
		}
		if err := ctx.Err(); err != nil {
			cancel()
			unusedProviderHold(ctx, reservation)
			return nil, &ProviderBudgetError{cause: err}
		}
	}
	response, err := provider.sendHTTP(req)
	if response != nil {
		responseReceived = true
		observation = readProviderRateLimits(response.Header, time.Now())
		captureProviderRateLimits(ctx, observation)
	}
	if err != nil {
		cancel()
		if reservation != nil {
			settleProviderBudget(ctx, reservation, ProviderBudgetResult{Uncertain: true})
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var inactivity *ProviderInactivityError
		if errors.As(err, &inactivity) {
			return nil, inactivity
		}
		var certificate *tls.CertificateVerificationError
		if errors.As(err, &certificate) {
			return nil, errors.New("AI provider certificate could not be verified")
		}
		return nil, errProviderTransport
	}
	if reservation != nil {
		response.Body = &budgetedProviderBody{ReadCloser: response.Body, reservation: reservation,
			ctx: ctx, cancel: cancel, status: response.StatusCode}
	}
	return response, nil
}

// providerBudgetContext gives the caller ownership of the request deadline.
// Failure paths cancel immediately. On success the response body takes over
// cancellation so streamed responses remain readable after the headers arrive.
func providerBudgetContext(ctx context.Context, reservation *ProviderBudgetReservation) (context.Context, context.CancelFunc) {
	if reservation == nil || reservation.Deadline.IsZero() {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, reservation.Deadline)
}

// Complete submits one model request and reads a size-bounded assistant response.
func (provider *ChatProvider) Complete(ctx context.Context, request Request) (Message, error) {
	if request.needsResponses() {
		return provider.completeResponses(ctx, request, nil)
	}
	response, err := provider.open(ctx, request, false)
	if err != nil {
		return Message{}, err
	}
	defer response.Body.Close()
	return provider.readCompletion(response, request)
}

// readCompletion decodes a bounded JSON response and preserves observed usage on provider failure.
func (provider *ChatProvider) readCompletion(response *http.Response, request Request) (Message, error) {
	raw, err := readProviderJSON(response, request.responseLimit().body)
	if err != nil {
		return Message{}, err
	}
	var parsed chatCompletion
	invalid := json.Unmarshal(raw, &parsed)
	output := Message{Usage: provider.usage(parsed, request.Model)}
	if invalid == nil && contextLimitFailure(parsed.Error) {
		return output, ErrContextLimitExceeded
	}
	if response.StatusCode != http.StatusOK {
		return output, generationHTTPError(response, parsed.Error)
	}
	if invalid == nil && len(parsed.Error) != 0 && string(parsed.Error) != "null" {
		return output, generationHTTPError(response, parsed.Error)
	}
	if invalid != nil || len(parsed.Choices) == 0 {
		return output, errors.New("AI provider response has no assistant message")
	}
	assistant := parsed.Choices[0].Message
	if assistant.Role != "assistant" {
		return output, errors.New("AI provider response has an unexpected role")
	}
	output.Role, output.Text = "assistant", assistant.Content
	for _, call := range assistant.ToolCalls {
		if call.Type != "function" {
			return output, errors.New("AI provider returned an unsupported tool type")
		}
		output.Calls = append(output.Calls, ToolCall{
			ID: call.ID, Name: call.Function.Name, Argument: json.RawMessage(call.Function.Arguments),
		})
	}
	return output, nil
}

// usage independently decodes provider metadata so malformed counts do not discard assistant output.
func (provider *ChatProvider) usage(response chatCompletion, model string) *TokenUsage {
	return provider.modelUsage(response.Usage, response.Model, response.Tier, model, "", chatUsage)
}

type usageFormat uint8

const (
	chatUsage usageFormat = iota
	responsesUsage
	imageUsage
)

// modelUsage normalizes measured counters and prices the physical request at response time.
func (provider *ChatProvider) modelUsage(rawUsage, rawModel, rawTier json.RawMessage, model, requestedTier string, format usageFormat) *TokenUsage {
	var values map[string]json.RawMessage
	if json.Unmarshal(rawUsage, &values) != nil || values == nil {
		return nil
	}
	inputName, outputName := "input_tokens", "output_tokens"
	if format == chatUsage {
		inputName, outputName = "prompt_tokens", "completion_tokens"
	}
	var prompt, completion map[string]json.RawMessage
	_ = json.Unmarshal(values[inputName+"_details"], &prompt)
	_ = json.Unmarshal(values[outputName+"_details"], &completion)
	usage := &TokenUsage{
		InputTokens:         readCount(values[inputName]),
		OutputTokens:        readCount(values[outputName]),
		TotalTokens:         readCount(values["total_tokens"]),
		CachedTokens:        readCount(prompt["cached_tokens"]),
		ReasoningTokens:     readCount(completion["reasoning_tokens"]),
		CacheWriteTokens:    readCount(prompt["cache_write_tokens"]),
		CacheWrite12hTokens: readCount(prompt["cache_write_12h_tokens"]),
	}
	var reported string
	_ = json.Unmarshal(rawModel, &reported)
	_ = json.Unmarshal(rawTier, &usage.ServiceTier)
	if reported != "" {
		model = reported
	}
	if format == imageUsage {
		var cached map[string]json.RawMessage
		_ = json.Unmarshal(prompt["cached_tokens_details"], &cached)
		usage.InputTextTokens = firstMeasuredCount(readCount(prompt["text_tokens"]), usage.InputTokens)
		knownZero := uint64(0)
		usage.InputImageTokens = firstMeasuredCount(readCount(prompt["image_tokens"]), &knownZero)
		usage.OutputImageTokens = firstMeasuredCount(readCount(completion["image_tokens"]), usage.OutputTokens)
		usage.CachedTextTokens = firstMeasuredCount(readCount(prompt["cached_text_tokens"]), readCount(cached["text_tokens"]), usage.CachedTokens)
		usage.CachedImageTokens = firstMeasuredCount(readCount(prompt["cached_image_tokens"]), readCount(cached["image_tokens"]))
	}
	if cost := reportedProviderCost(provider.name, values); cost != nil {
		usage.CostUSD, usage.CostSource = cost, "provider_reported"
		return usage
	}
	if format == imageUsage {
		if price, known := pinnedRates.Images[canonicalPricedModel(model)]; provider.name == "openai" && known {
			usage.CostUSD = price.estimate(*usage)
		}
		if usage.CostUSD != nil {
			usage.CostSource = "catalog:" + pinnedRates.Version
		}
		return usage
	}
	invalidCache := malformedCount(prompt["cached_tokens"], usage.CachedTokens) ||
		malformedCount(prompt["cache_write_tokens"], usage.CacheWriteTokens) ||
		malformedCount(prompt["cache_write_12h_tokens"], usage.CacheWrite12hTokens)
	if invalidCache {
		return usage
	}
	tier := usage.ServiceTier
	if tier == "" && (requestedTier == "" || requestedTier == "default") {
		tier = "default"
	}
	if provider.prices != nil {
		if price, known := provider.prices[model]; known && tier == "default" && valueOr(usage.CacheWrite12hTokens, 0) == 0 {
			usage.CostUSD = price.Estimate(*usage)
		}
		if usage.CostUSD != nil {
			usage.CostSource = "application"
		}
		return usage
	}
	if price, known := pinnedRates.Models[canonicalPricedModel(model)]; provider.name == "openai" && known {
		usage.CostUSD = price.estimate(*usage, tier, time.Now())
	}
	if usage.CostUSD != nil {
		usage.CostSource = "catalog:" + pinnedRates.Version
	}
	return usage
}

// malformedCount distinguishes an invalid reported count from an absent count.
func malformedCount(raw json.RawMessage, count *uint64) bool {
	return len(raw) > 0 && count == nil && string(raw) != "null"
}
