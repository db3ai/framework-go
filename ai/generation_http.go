package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const maxEmbeddingDimensions = 65_536
const maxImageResponseBytes = 32 << 20

// ProviderHTTPError identifies a provider rejection without retaining its raw error or prompt.
type ProviderHTTPError struct {
	Status     int
	Code       string
	RetryAfter time.Duration
}

// Error formats a safe diagnostic for failures from the configured model provider.
func (failure *ProviderHTTPError) Error() string {
	if failure.Status == http.StatusOK && failure.Code != "" {
		return "AI provider reported " + failure.Code
	}
	return fmt.Sprintf("AI provider returned HTTP %d", failure.Status)
}

// CompleteText sends exactly one prompt with provider storage disabled.
func (provider *ChatProvider) CompleteText(ctx context.Context, input TextInput, schema *TextSchema) (Message, error) {
	if input.Providers != nil {
		return Message{}, errors.New("an AI provider selection requires configured provider connections")
	}
	return provider.completeText(ctx, input, schema, true)
}

// completeText includes OpenAI's tier only on connections that accept it.
func (provider *ChatProvider) completeText(ctx context.Context, input TextInput, schema *TextSchema, sendTier bool) (Message, error) {
	input, err := input.normalized()
	if err != nil {
		return Message{}, err
	}
	body := map[string]any{
		"model": input.Model, "instructions": input.Instructions, "input": input.Input,
		"store": false,
	}
	if sendTier {
		body["service_tier"] = input.ServiceTier
	}
	if input.MaxOutputTokens != 0 {
		body["max_output_tokens"] = input.MaxOutputTokens
	}
	estimate := approximateTextTokens(input.Input) + approximateTextTokens(input.Instructions) + input.MaxOutputTokens
	if schema != nil {
		body["text"] = schema.responsesFormat()
		estimate += approximateTextTokens(string(schema.Schema))
	}
	ctx = withBudgetOperation(ctx, directTextOperation(schema))
	response, err := provider.postJSON(ctx, "responses", input.Model, estimate, body, false)
	if err != nil {
		return Message{}, err
	}
	defer response.Body.Close()
	message, err := provider.readResponsesJSON(response, input.Model, input.ServiceTier, nil, true, maxChatResponseBytes)
	if err == nil && (len(message.Calls) != 0 || strings.TrimSpace(message.Text) == "") {
		return Message{Usage: message.Usage}, errors.New("AI provider returned no direct text")
	}
	return Message{Role: message.Role, Text: message.Text, Usage: message.Usage}, err
}

// Embed requests one floating-point vector on the configured HTTPS account.
func (provider *ChatProvider) Embed(ctx context.Context, input EmbeddingInput) (EmbeddingResult, error) {
	if err := input.validate(); err != nil {
		return EmbeddingResult{}, err
	}
	body := struct {
		EmbeddingInput
		EncodingFormat string `json:"encoding_format"`
	}{input, "float"}
	response, err := provider.postJSON(withBudgetOperation(ctx, embeddingOperation), "embeddings", input.Model, approximateTextTokens(input.Text), body, false)
	if err != nil {
		return EmbeddingResult{}, err
	}
	defer response.Body.Close()
	var payload struct {
		Usage   json.RawMessage
		Data    []struct{ Embedding []*float64 }
		Failure json.RawMessage `json:"error"`
	}
	invalid := readGenerationJSON(response, maxChatResponseBytes, &payload)
	result := EmbeddingResult{Model: input.Model, Usage: provider.modelUsage(payload.Usage, nil, nil, input.Model, "", chatUsage)}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return result, generationHTTPError(response, payload.Failure)
	}
	if invalid != nil {
		return result, invalid
	}
	if len(payload.Data) != 1 || len(payload.Data[0].Embedding) == 0 || len(payload.Data[0].Embedding) > maxEmbeddingDimensions {
		return result, errors.New("AI provider returned an invalid embedding")
	}
	vector := make([]float64, 0, len(payload.Data[0].Embedding))
	for _, number := range payload.Data[0].Embedding {
		if number == nil || math.IsNaN(*number) || math.IsInf(*number, 0) {
			return result, errors.New("AI provider returned an invalid embedding number")
		}
		vector = append(vector, *number)
	}
	result.Vector = vector
	return result, nil
}

// GenerateImage decodes an image from the provider response and verifies its requested format.
func (provider *ChatProvider) GenerateImage(ctx context.Context, input ImageInput) (ImageResult, error) {
	input, err := input.normalized()
	if err != nil {
		return ImageResult{}, err
	}
	response, err := provider.postJSON(withBudgetOperation(ctx, imageOperation), "images/generations", input.Model, approximateTextTokens(input.Prompt), input, false)
	if err != nil {
		return ImageResult{}, err
	}
	defer response.Body.Close()
	var payload struct {
		Usage json.RawMessage
		Data  []struct {
			Bytes []byte `json:"b64_json"`
		}
		Failure json.RawMessage `json:"error"`
	}
	invalid := readGenerationJSON(response, maxImageResponseBytes, &payload)
	result := ImageResult{Model: input.Model, OutputFormat: input.OutputFormat, Usage: provider.modelUsage(payload.Usage, nil, nil, input.Model, "", imageUsage)}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return result, generationHTTPError(response, payload.Failure)
	}
	if invalid != nil {
		return result, invalid
	}
	if len(payload.Data) != 1 || http.DetectContentType(payload.Data[0].Bytes) != "image/"+input.OutputFormat {
		return result, errors.New("AI provider returned bytes outside the requested image format")
	}
	result.Bytes = payload.Data[0].Bytes
	return result, nil
}

// readGenerationJSON consumes at most one bounded response before decoding its typed fields.
func readGenerationJSON(response *http.Response, limit int64, payload any) error {
	data, err := readProviderJSON(response, limit)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, payload); err != nil {
		return errors.New("AI provider returned an invalid JSON response")
	}
	return nil
}

// generationHTTPError exposes recognized capacity/quota codes and a usable relative retry hint.
func generationHTTPError(response *http.Response, raw json.RawMessage) error {
	return providerWireFailure(response.StatusCode, response.Header, raw)
}

// providerWireFailure classifies known codes without exposing provider diagnostics.
func providerWireFailure(status int, headers http.Header, raw json.RawMessage) *ProviderHTTPError {
	var wire struct{ Code, Type, Message string }
	_ = json.Unmarshal(raw, &wire)
	failure := &ProviderHTTPError{Status: status}
	if wire.Code == "" {
		wire.Code = wire.Type
	}
	switch wire.Code {
	case "rate_limit_exceeded", "insufficient_quota", "billing_hard_limit_reached", "invalid_api_key", "content_policy_violation",
		"overloaded", "overloaded_error", "server_error", "service_unavailable":
		failure.Code = wire.Code
	default:
		if strings.Contains(strings.ToLower(wire.Message), "no credits remaining") {
			failure.Code = "insufficient_quota"
		}
	}
	for _, header := range []struct {
		name string
		unit time.Duration
	}{{"Retry-After-Ms", time.Millisecond}, {"Retry-After", time.Second}} {
		delay, err := strconv.ParseInt(strings.TrimSpace(headers.Get(header.name)), 10, 64)
		if err == nil && delay > 0 && delay <= int64(math.MaxInt64/header.unit) {
			failure.RetryAfter = time.Duration(delay) * header.unit
			break
		}
	}
	return failure
}

// approximateTextTokens supplies a bounded reservation estimate for provider input text.
func approximateTextTokens(text string) uint64 { return uint64(max(1, (len(text)+3)/4)) }
