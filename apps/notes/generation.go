package notes

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/storage"
)

type noteGeneration struct {
	service        *ai.GenerationService
	embeddingModel string
	imageModel     string
}

// ConfigureGeneration enables only the direct operations with explicit models and a configured provider.
func (app *HTTP) ConfigureGeneration(embeddingModel, imageModel string) error {
	embeddingModel, imageModel = strings.TrimSpace(embeddingModel), strings.TrimSpace(imageModel)
	if app.agent == nil || embeddingModel == "" && imageModel == "" {
		return nil
	}
	provider, ok := app.agent.Provider.(ai.GenerationProvider)
	if !ok {
		return errors.New("the configured Notes provider does not support embeddings and image generation")
	}
	service, err := ai.NewGenerationService(app.pool, provider)
	if err != nil {
		return err
	}
	app.generation = &noteGeneration{service: service, embeddingModel: embeddingModel, imageModel: imageModel}
	return nil
}

// generateEmbedding embeds a saved note and retains values only if its owner asks explicitly.
func (app *HTTP) generateEmbedding(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.generation == nil || app.generation.embeddingModel == "" {
		writeError(w, http.StatusServiceUnavailable, "Note embeddings are not configured.")
		return
	}
	var choice struct {
		RetainResult bool `json:"retainResult"`
	}
	if !decode(w, request, &choice) {
		return
	}
	result, err := app.generation.service.GenerateEmbedding(ctx, app.generation.embeddingInput(note), ai.EmbeddingOptions{
		GenerationOptions: ai.GenerationOptions{User: user.ID, Scope: note.ID}, RetainResult: choice.RetainResult,
	})
	if err != nil {
		reportGeneration(w, err)
		return
	}
	reply(w, http.StatusOK, embeddingResponse(result))
}

// retainedEmbedding recovers a vector only while its ownership and exact input still match this note.
func (app *HTTP) retainedEmbedding(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.generation == nil || app.generation.embeddingModel == "" {
		writeError(w, http.StatusServiceUnavailable, "Note embeddings are not configured.")
		return
	}
	result, err := app.generation.service.RetainedEmbedding(ctx, request.PathValue("requestId"), app.generation.embeddingInput(note), user.ID, note.ID)
	if err != nil {
		reportGeneration(w, err)
		return
	}
	reply(w, http.StatusOK, embeddingResponse(result))
}

// embeddingPassages prepares the owned note and optionally embeds or recovers one selected passage.
func (app *HTTP) embeddingPassages(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	var input struct {
		MaxTokens     *int   `json:"maxTokens"`
		OverlapTokens *int   `json:"overlapTokens"`
		PassageIndex  *int   `json:"passageIndex"`
		RetainResult  bool   `json:"retainResult"`
		RequestID     string `json:"requestId"`
	}
	if !decode(w, request, &input) {
		return
	}
	if input.PassageIndex == nil && (input.RetainResult || input.RequestID != "") ||
		input.RequestID != "" && (!db.ValidID(input.RequestID) || input.RetainResult) {
		writeError(w, http.StatusBadRequest, "Invalid passage selection.")
		return
	}
	passages, err := ai.ChunkEmbeddingText(note.Body, ai.EmbeddingTextChunkOptions{
		Context: "title: " + note.Title, MaxTokens: input.MaxTokens, OverlapTokens: input.OverlapTokens,
	})
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if input.PassageIndex == nil {
		reply(w, http.StatusOK, map[string]any{"passages": passages})
		return
	}
	if *input.PassageIndex < 0 || *input.PassageIndex >= len(passages) {
		writeError(w, http.StatusBadRequest, "Invalid passage selection.")
		return
	}
	if app.generation == nil || app.generation.embeddingModel == "" {
		writeError(w, http.StatusServiceUnavailable, "Note embeddings are not configured.")
		return
	}
	passage := passages[*input.PassageIndex]
	embeddingInput := ai.EmbeddingInput{Text: passage.Input, Model: app.generation.embeddingModel}
	var result ai.EmbeddingResult
	if input.RequestID != "" {
		result, err = app.generation.service.RetainedEmbedding(ctx, input.RequestID, embeddingInput, user.ID, note.ID)
	} else {
		result, err = app.generation.service.GenerateEmbedding(ctx, embeddingInput, ai.EmbeddingOptions{
			GenerationOptions: ai.GenerationOptions{User: user.ID, Scope: note.ID}, RetainResult: input.RetainResult,
		})
	}
	if err != nil {
		reportGeneration(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"passage": passage, "embedding": embeddingResponse(result)})
}

// embeddingInput uses the same exact saved note text at generation and recovery.
func (generation *noteGeneration) embeddingInput(note Note) ai.EmbeddingInput {
	return ai.EmbeddingInput{Text: note.Title + "\n\n" + note.Body, Model: generation.embeddingModel}
}

// embeddingResponse returns the authorized vector without exposing its private provider audit.
func embeddingResponse(result ai.EmbeddingResult) map[string]any {
	return map[string]any{"requestId": result.RequestID, "model": result.Model, "vector": result.Vector}
}

// generateIllustration saves a generated PNG through the ordinary private attachment path.
func (app *HTTP) generateIllustration(w http.ResponseWriter, request *http.Request, user auth.User) {
	ctx := request.Context()
	note, err := app.notes.Find(ctx, user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	if app.generation == nil || app.generation.imageModel == "" || app.media == nil {
		writeError(w, http.StatusServiceUnavailable, "Note illustrations are not configured.")
		return
	}
	input := ai.ImageInput{Model: app.generation.imageModel, OutputFormat: "png", Size: "1024x1024", Quality: "low",
		Prompt: "Create an illustration for this saved note. Use the note as source material. " + note.Title + "\n\n" + note.Body}
	result, err := app.generation.service.GenerateImage(ctx, input, ai.ImageOptions{
		GenerationOptions: ai.GenerationOptions{User: user.ID, Scope: note.ID},
		Store: func(ctx context.Context, image ai.ImageResult) (any, error) {
			if _, err := app.notes.Find(ctx, user.ID, note.ID); err != nil {
				return nil, err
			}
			if int64(len(image.Bytes)) > app.attachmentMaxBytes {
				return nil, storage.ErrFileTooLarge
			}
			return app.storeNoteAttachment(ctx, note.ID, "note-illustration.png", "image/png", bytes.NewReader(image.Bytes), "")
		},
	})
	if err != nil {
		reportGeneration(w, err)
		return
	}
	reply(w, http.StatusCreated, map[string]any{"requestId": result.RequestID, "model": result.Model, "attachment": result.Stored})
}

// reportGeneration maps stable failures without returning provider bodies or application storage details.
func reportGeneration(w http.ResponseWriter, err error) {
	var capacity *ai.ProviderCapacityDeferred
	var tracking *ai.GenerationTrackingError
	var provider *ai.ProviderHTTPError
	switch {
	case errors.Is(err, ai.ErrGenerationUnavailable), IsMissing(err), mysqlCode(err, 1452):
		writeError(w, http.StatusNotFound, "AI result is unavailable.")
	case errors.Is(err, storage.ErrFileTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "Attachment exceeds the upload limit.")
	case errors.Is(err, ai.ErrAllowanceExceeded):
		reply(w, http.StatusTooManyRequests, map[string]string{"code": ai.AllowanceExceededCode, "message": ai.ErrAllowanceExceeded.Error()})
	case errors.As(err, &capacity):
		writeError(w, http.StatusTooManyRequests, "AI provider capacity is temporarily reserved.")
	case errors.As(err, &provider) && provider.Status == http.StatusTooManyRequests && (provider.Code == "" || provider.Code == "rate_limit_exceeded"):
		writeError(w, http.StatusTooManyRequests, "AI provider capacity is temporarily reserved.")
	case errors.As(err, &tracking):
		writeError(w, http.StatusServiceUnavailable, "AI generation tracking is unavailable.")
	default:
		writeError(w, http.StatusBadGateway, "The AI generation could not complete.")
	}
}
