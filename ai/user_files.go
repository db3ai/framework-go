package ai

import (
	"context"
	"errors"
	"net/http"

	"github.com/db3ai/framework-go/db"
)

// MaxUserFiles bounds the number of managed files on one user message.
const MaxUserFiles = 8

const maxModelImageBytes = 8 << 20
const maxModelImageInputBytes = 16 << 20

// ErrUserFiles identifies malformed file references at an admission boundary.
var ErrUserFiles = errors.New("invalid attached file identifiers")

// ModelImage is an ephemeral raster input derived from an authorized private file.
type ModelImage struct {
	MediaType string
	Bytes     []byte `json:"-"`
}

// UserInputPart carries user text or one application-authorized image in wire order.
type UserInputPart struct {
	Text  string
	Image *ModelImage
	// Detail selects auto, low or high for an image. Empty uses auto.
	Detail string
}

// validateInputParts checks the shape and counts each inline raster against the same request budget.
func validateInputParts(message Message, count, imageBytes *int) error {
	if len(message.Parts) == 0 {
		return nil
	}
	if message.Role != "user" || message.Text != "" || len(message.Files)+len(message.Images)+len(message.Documents) != 0 {
		return ErrUserFiles
	}
	for _, part := range message.Parts {
		if part.Image == nil {
			if part.Detail != "" {
				return ErrUserFiles
			}
			continue
		}
		if part.Text != "" || !part.Image.valid() ||
			(part.Detail != "" && part.Detail != "auto" && part.Detail != "low" && part.Detail != "high") ||
			*count >= MaxUserFiles || len(part.Image.Bytes) > maxModelImageInputBytes-*imageBytes {
			return ErrUserFiles
		}
		*count += 1
		*imageBytes += len(part.Image.Bytes)
	}
	return nil
}

// imageDetail supplies the provider default after validation.
func (part UserInputPart) imageDetail() string {
	if part.Detail == "" {
		return "auto"
	}
	return part.Detail
}

// ResolveUserImage reads an authorized managed file for a model call. The
// application binds this callback to the conversation's current actor and scope.
type ResolveUserImage func(context.Context, string) (ModelImage, error)

// IsModelImageType reports the raster formats accepted by the model adapters.
func IsModelImageType(mimeType string) bool {
	switch mimeType {
	case "image/png", "image/jpeg", "image/webp", "image/gif":
		return true
	default:
		return false
	}
}

// ValidateUserFiles checks bounded media identities after the application authorizes them.
func ValidateUserFiles(files []string) error {
	if len(files) > MaxUserFiles {
		return ErrUserFiles
	}
	for _, file := range files {
		if !db.ValidID(file) {
			return ErrUserFiles
		}
	}
	return nil
}

// valid checks supported raster signatures and the per-image resource bound.
func (image ModelImage) valid() bool {
	return len(image.Bytes) > 0 && len(image.Bytes) <= maxModelImageBytes &&
		IsModelImageType(image.MediaType) && http.DetectContentType(image.Bytes) == image.MediaType
}

// modelInput resolves media for the current provider call without modifying saved history.
// Recent user messages get the attachment budget first. Output preserves the original message order.
func (agent Agent) modelInput(ctx context.Context, history []Message) ([]Message, error) {
	var input []Message
	var imageBytes, count int
	var documentBytes int64
	loaded := map[string]UserAttachment{}
	for index := len(history) - 1; index >= 0; index-- {
		message := history[index]
		if len(message.Files) == 0 {
			continue
		}
		if input == nil {
			input = append([]Message(nil), history...)
		}
		if message.Role != "user" || ValidateUserFiles(message.Files) != nil {
			return nil, ErrUserFiles
		}
		input[index].Images = nil
		input[index].Documents = nil
		for _, id := range message.Files {
			resolved, found := loaded[id]
			if !found && count < MaxUserFiles {
				resolved = agent.readAttachment(ctx, id)
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				// Discard excess raster bytes before retaining the per-call deduplication entry.
				if resolved.Image != nil && len(resolved.Image.Bytes) > maxModelImageInputBytes-imageBytes {
					resolved = UserAttachment{}
				}
				loaded[id] = resolved
			}
			switch {
			case count < MaxUserFiles && resolved.Image != nil && len(resolved.Image.Bytes) <= maxModelImageInputBytes-imageBytes:
				input[index].Images = append(input[index].Images, *resolved.Image)
				imageBytes += len(resolved.Image.Bytes)
				count++
			case count < MaxUserFiles && resolved.Document != nil && resolved.Document.Size <= maxDocumentInputBytes-documentBytes:
				document := *resolved.Document
				precedingImages := len(input[index].Images)
				document.precedingImages = &precedingImages
				input[index].Documents = append(input[index].Documents, document)
				documentBytes += resolved.Document.Size
				count++
			default:
				input[index].Text += "\n(An attached file, " + id + ", can no longer be shown.)"
			}
		}
	}
	if input == nil {
		return history, nil
	}
	// Spend the remaining image allowance after admitting the original user files.
	for i := len(input) - 1; i >= 0 && count < MaxUserFiles && imageBytes < maxModelImageInputBytes; i-- {
		if len(input[i].Files) == 0 {
			continue
		}
		for j := range input[i].Documents {
			doc := &input[i].Documents[j]
			resolve := doc.Pictures
			doc.Pictures = nil
			if resolve == nil || count >= MaxUserFiles || imageBytes >= maxModelImageInputBytes {
				continue
			}
			err := resolve(ctx, func(pic DocumentPicture) bool {
				size := len(pic.Image.Bytes)
				if count >= MaxUserFiles || size > maxModelImageInputBytes-imageBytes || !pic.Image.valid() || len(pic.Alt) > 2048 || len(pic.Before) > 1280 || len(pic.After) > 1280 {
					return false
				}
				doc.pictures = append(doc.pictures, pic)
				imageBytes += size
				count++
				return count < MaxUserFiles && imageBytes < maxModelImageInputBytes
			})
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err != nil {
				return nil, ErrUserFiles
			}
		}
	}
	return input, nil
}

// readAttachment accepts one authorized raster or one document source for the exact managed identity.
func (agent Agent) readAttachment(ctx context.Context, id string) UserAttachment {
	if agent.ResolveUserFile != nil {
		attachment, err := agent.ResolveUserFile(ctx, id)
		if err == nil &&
			(attachment.Image != nil && attachment.Document == nil && attachment.Image.valid() ||
				attachment.Document != nil && attachment.Image == nil && attachment.Document.FileID == id && attachment.Document.valid()) {
			return attachment
		}
	} else if agent.ResolveUserImage != nil {
		image, err := agent.ResolveUserImage(ctx, id)
		if err == nil && image.valid() {
			return UserAttachment{Image: &image}
		}
	}
	return UserAttachment{}
}
