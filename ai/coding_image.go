package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf16"
)

const (
	codingImageToolName = "view_image"
	codingImageBytes    = 20_000_000
	codingImageSide     = 2048
)

// CodingImageReader opens an authorized workspace image under the supplied byte limit.
// A nil result means the file is missing. The workspace owns path and permission checks.
type CodingImageReader func(ctx context.Context, path string, maxBytes int64) ([]byte, error)

// CodingImagePreview contains the rendered WebP and its output dimensions.
type CodingImagePreview struct {
	WebP          []byte
	Width, Height int
}

// CodingImageRenderer returns a bounded WebP preview without enlarging the source.
type CodingImageRenderer func(ctx context.Context, data []byte, maxSide int) (CodingImagePreview, error)

type codingImageReceipt struct {
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
	Path    string `json:"path,omitempty"`
	Width   int    `json:"width,omitempty"`
	Height  int    `json:"height,omitempty"`
	Note    string `json:"note,omitempty"`
}

type toolImageOutput struct {
	receipt codingImageReceipt
	image   ModelImage
}

// NewCodingImageViewer exposes workspace images through the application's authorized reader and codec.
// Only the receipt is saved. The preview bytes live in the current Responses turn.
func NewCodingImageViewer(read CodingImageReader, render CodingImageRenderer) (Tool, error) {
	if read == nil || render == nil {
		return Tool{}, errors.New("a coding image viewer requires a workspace reader and renderer")
	}
	return Tool{
		Title: "View image", viewImage: true,
		ToolDefinition: ToolDefinition{
			Name: codingImageToolName, Description: "Look at an image, such as a screenshot.",
			Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string","minLength":1,"maxLength":1000,"description":"Image file path."}},"required":["path"],"additionalProperties":false}`),
		},
		// Checks bounds before handing the transient picture to the agent result transport.
		Call: func(ctx context.Context, arguments json.RawMessage) (any, error) {
			return viewWorkspaceImage(ctx, arguments, read, render)
		},
	}, nil
}

// viewWorkspaceImage renders a small preview or returns a refusal the model can act on.
func viewWorkspaceImage(ctx context.Context, arguments json.RawMessage, read CodingImageReader, render CodingImageRenderer) (any, error) {
	var input struct {
		Path string `json:"path"`
	}
	if json.Unmarshal(arguments, &input) != nil || input.Path == "" || len(utf16.Encode([]rune(input.Path))) > 1000 {
		return imageRefusal("Use a workspace image path of 1 to 1000 characters."), nil
	}
	bytes, readErr := read(ctx, strings.TrimSpace(input.Path), codingImageBytes)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if readErr != nil {
		return imageRefusal(readErr.Error()), nil
	}
	if bytes == nil {
		return imageRefusal(input.Path + " does not exist."), nil
	}
	if len(bytes) > codingImageBytes {
		return imageRefusal(fmt.Sprintf("%s is larger than %d bytes.", input.Path, codingImageBytes)), nil
	}
	preview, renderErr := render(ctx, bytes, codingImageSide)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	image := ModelImage{MediaType: "image/webp", Bytes: preview.WebP}
	if renderErr != nil || !image.valid() || preview.Width < 1 || preview.Height < 1 ||
		preview.Width > codingImageSide || preview.Height > codingImageSide {
		return imageRefusal(input.Path + " could not be read as an image."), nil
	}
	return toolImageOutput{
		receipt: codingImageReceipt{
			Status: "success", Path: input.Path, Width: preview.Width, Height: preview.Height,
			Note: "The picture was shown in the turn that viewed it and is not kept in the conversation.",
		},
		image: image,
	}, nil
}

// imageRefusal reports an image the tool could not make available to the model.
func imageRefusal(message string) codingImageReceipt {
	return codingImageReceipt{Status: "error", Message: message}
}
