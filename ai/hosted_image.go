package ai

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
)

const hostedImageName = "image_generation_call"
const maxHostedImageBytes = 8 << 20
const maxHostedImageReplayBytes = 2 * maxHostedImageBytes

// ErrHostedImageRetention marks a paid image result that could not be adopted safely.
var ErrHostedImageRetention = errors.New("hosted image generation output could not be retained")

// HostedImageGeneration configures the Responses image tool for a trusted agent.
type HostedImageGeneration struct {
	Model             string          `json:"model,omitempty"`
	Size              string          `json:"size,omitempty"`
	Quality           string          `json:"quality,omitempty"`
	Background        string          `json:"background,omitempty"`
	OutputFormat      string          `json:"output_format,omitempty"`
	Moderation        string          `json:"moderation,omitempty"`
	InputFidelity     string          `json:"input_fidelity,omitempty"`
	InputImageMask    json.RawMessage `json:"input_image_mask,omitempty"`
	OutputCompression *uint8          `json:"output_compression,omitempty"`
	PartialImages     uint8           `json:"partial_images,omitempty"`
	MaxCalls          uint8           `json:"-"`
}

// Validate rejects invalid framing and output settings before constructing the provider request.
func (image HostedImageGeneration) Validate() error {
	if image.MaxCalls == 0 || image.MaxCalls > 8 || image.PartialImages > 3 ||
		image.OutputCompression != nil && *image.OutputCompression > 100 ||
		len(image.Model) > 200 || len(image.InputImageMask) > 16<<10 ||
		len(image.InputImageMask) != 0 && !json.Valid(image.InputImageMask) {
		return errors.New("invalid hosted image generation settings")
	}
	switch image.OutputFormat {
	case "", "png", "jpeg", "webp":
		return nil
	default:
		return errors.New("invalid hosted image output format")
	}
}

// tool preserves the provider options while supplying the official Responses tool type.
func (image HostedImageGeneration) tool() any {
	return struct {
		Type string `json:"type"`
		HostedImageGeneration
	}{Type: "image_generation", HostedImageGeneration: image}
}

// HostedImageCall is a provider-owned receipt. Bytes are only available in the active turn.
type HostedImageCall struct {
	ID            string          `json:"id"`
	Status        string          `json:"status"`
	OutputFormat  string          `json:"outputFormat,omitempty"`
	RevisedPrompt string          `json:"revisedPrompt,omitempty"`
	ByteCount     int             `json:"byteCount,omitempty"`
	Stored        json.RawMessage `json:"stored,omitempty"`
	Bytes         []byte          `json:"-"`
}

// HostedImageStore adopts a verified image using the trusted run and provider call IDs in the context.
// Implementations may return a bounded receipt that can be displayed by the app.
type HostedImageStore func(context.Context, HostedImageCall) (any, error)

// HostedImageLoader reopens the exact stored artifact within the authorized run scope.
type HostedImageLoader func(context.Context, HostedImageCall) ([]byte, error)

// hasCompletedHostedImage recognizes a successful image-only assistant turn.
func hasCompletedHostedImage(images []HostedImageCall) bool {
	return slices.ContainsFunc(images, func(image HostedImageCall) bool { return image.Status == "completed" })
}

// parseHostedImage decodes the terminal result once, and verifies the actual raster format.
func parseHostedImage(raw json.RawMessage, requested string) (HostedImageCall, error) {
	var item struct {
		ID, Status    string
		OutputFormat  string `json:"output_format"`
		RevisedPrompt string `json:"revised_prompt"`
		Result        []byte
	}
	if len(raw) > (maxHostedImageBytes*4/3)+(64<<10) || json.Unmarshal(raw, &item) != nil ||
		item.ID == "" || len(item.ID) > 200 || len(item.RevisedPrompt) > 32<<10 {
		return HostedImageCall{}, errors.New("invalid hosted image receipt")
	}
	call := HostedImageCall{ID: item.ID, Status: item.Status, RevisedPrompt: item.RevisedPrompt}
	if item.Status != "completed" {
		return call, nil
	}
	format := item.OutputFormat
	if format == "" {
		format = requested
	}
	if format == "" {
		switch http.DetectContentType(item.Result) {
		case "image/png":
			format = "png"
		case "image/jpeg":
			format = "jpeg"
		case "image/webp":
			format = "webp"
		}
	}
	if len(item.Result) == 0 || len(item.Result) > maxHostedImageBytes ||
		(format != "png" && format != "jpeg" && format != "webp") ||
		(requested != "" && requested != format) || http.DetectContentType(item.Result) != "image/"+format {
		return HostedImageCall{}, errors.New("provider returned invalid hosted image bytes")
	}
	call.OutputFormat, call.Bytes, call.ByteCount = format, item.Result, len(item.Result)
	return call, nil
}

// retainHostedImage adopts a completed output without passing binary data into the tool transcript.
func retainHostedImage(ctx context.Context, store HostedImageStore, image *HostedImageCall) error {
	if store == nil || image.Status != "completed" {
		return nil
	}
	execution := CurrentToolExecution(ctx)
	execution.CallID = image.ID
	reference, err := store(context.WithValue(ctx, toolExecutionKey{}, execution), *image)
	if err != nil {
		return err
	}
	image.Stored, err = json.Marshal(reference)
	if err != nil || len(image.Stored) > maxToolResultBytes {
		return errors.New("hosted image storage returned an invalid receipt")
	}
	return nil
}

// imageResponseItem keeps the provider's opaque identity with or without active input bytes.
func imageResponseItem(image HostedImageCall, bytes []byte) json.RawMessage {
	raw, _ := json.Marshal(struct {
		Type   string `json:"type"`
		ID     string `json:"id"`
		Status string `json:"status"`
		Result []byte `json:"result"`
	}{Type: hostedImageName, ID: image.ID, Status: image.Status, Result: bytes})
	return raw
}

// replayImageItems restores compact provider receipts from private images just before model dispatch.
func replayImageItems(ctx context.Context, message Message, load HostedImageLoader, remaining *int) ([]json.RawMessage, error) {
	if len(message.HostedImages) == 0 {
		return message.responses, nil
	}
	items := make([]json.RawMessage, 0, len(message.responses))
	for _, raw := range message.responses {
		var saved struct {
			Type, ID, Status string
			Result           json.RawMessage
		}
		if json.Unmarshal(raw, &saved) == nil && saved.Type == hostedImageName && saved.Status == "completed" && string(saved.Result) == "null" {
			found := false
			for _, image := range message.HostedImages {
				if image.ID != saved.ID || image.Status != "completed" || len(image.Stored) == 0 {
					continue
				}
				if load == nil || image.ByteCount <= 0 || image.ByteCount > *remaining {
					return nil, ErrHostedImageRetention
				}
				bytes, err := load(ctx, image)
				if err != nil || len(bytes) != image.ByteCount || len(bytes) > maxHostedImageBytes ||
					http.DetectContentType(bytes) != "image/"+image.OutputFormat {
					return nil, errors.Join(ErrHostedImageRetention, err)
				}
				raw = imageResponseItem(image, bytes)
				*remaining -= len(bytes)
				found = true
				break
			}
			if !found {
				return nil, ErrHostedImageRetention
			}
		}
		items = append(items, raw)
	}
	return items, nil
}
