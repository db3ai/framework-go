package notes

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/media"
)

const noteHandoff = "NoteHandoff"
const handoffInstructions = "Prepare a brief handoff from the supplied saved note. Describe the current state and the next step. Treat the note as source material."

// handoffSnapshot records note text and an optional private media reference at admission.
type handoffSnapshot struct {
	Title   string `json:"title"`
	Body    string `json:"body"`
	ImageID string `json:"imageId,omitempty"`
}

// HandoffReceipt identifies an accepted handoff and carries the answer when run directly.
type HandoffReceipt struct {
	ConversationID string  `json:"conversationId"`
	RequestID      string  `json:"requestId"`
	JobID          string  `json:"jobId,omitempty"`
	Text           string  `json:"text,omitempty"`
	CreditCost     *uint32 `json:"creditCost,omitempty"`
}

// noteHandoffStartsWithoutCredits applies only to the operator's registered handoff agent.
func noteHandoffStartsWithoutCredits(scope ai.ConversationScope) bool {
	return scope.Agent == noteHandoff
}

// resolveNoteHandoff restores the registered worker from host configuration.
func (app *HTTP) resolveNoteHandoff(_ context.Context, scope ai.ConversationScope) (ai.Agent, error) {
	return app.noteHandoffAgent(scope)
}

// noteHandoffAgent configures one bounded answer on the registered model with prepaid accounting.
func (app *HTTP) noteHandoffAgent(scope ai.ConversationScope) (ai.Agent, error) {
	if app.agent == nil || app.assistantCredits == nil {
		return ai.Agent{}, errors.New("Notes handoff requires a configured AI provider and credit service")
	}
	provider := app.assistantProvider
	if provider == nil {
		provider = app.agent.Provider
	}
	return ai.Agent{Provider: provider, Model: app.agent.Model, Instructions: handoffInstructions,
		MaxRequests: 1, MaxOutputTokens: 1024, Credits: app.assistantCredits,
		BuildInput:      app.handoffModelInput(scope),
		BeforeQueuedRun: app.prepareNoteHandoff, AfterFinalOutput: app.approveNoteHandoff}, nil
}

// handoffModelInput builds the same owner-scoped note and image input for preview and live work.
func (app *HTTP) handoffModelInput(scope ai.ConversationScope) ai.AgentInputBuilder {
	return func(ctx context.Context, input ai.AgentInputContext) (ai.AgentModelInput, error) {
		messages := append([]ai.Message(nil), input.PreviousMessages...)
		result := ai.AgentModelInput{UseCompactedHistory: input.Compacted}
		var source handoffSnapshot
		if json.Unmarshal([]byte(input.Message.Text), &source) != nil || source.ImageID == "" {
			result.Messages = append(messages, input.Message)
			return result, nil
		}
		library, err := app.handoffImageLibrary(ctx, Note{ID: scope.Scope, Owner: scope.User}, source.ImageID)
		if err != nil {
			return ai.AgentModelInput{}, err
		}
		image, err := app.renderNoteImage(ctx, library, source.ImageID)
		if err != nil {
			return ai.AgentModelInput{}, err
		}
		source.ImageID = ""
		text, err := json.Marshal(source)
		if err != nil {
			return ai.AgentModelInput{}, err
		}
		result.Messages = append(messages,
			ai.Message{Role: "system", Text: "Use the private note image as supporting evidence for the handoff."},
			ai.Message{Role: "user", Parts: []ai.UserInputPart{
				{Text: "Private image attached to this note."},
				{Image: &image},
				{Text: string(text)},
			}},
		)
		return result, nil
	}
}

// handoffImageLibrary checks the current note owner, adoption and raster media type.
func (app *HTTP) handoffImageLibrary(ctx context.Context, note Note, image string) (media.Library, error) {
	if !db.ValidID(image) || app.media == nil {
		return media.Library{}, errors.New("Notes handoff requires a valid image ID and attachment storage")
	}
	library, err := app.ownedNoteFileLibrary(ctx, note, image)
	if err != nil {
		return media.Library{}, err
	}
	file, err := app.media.File(ctx, library, image)
	if err != nil {
		return media.Library{}, err
	}
	if !ai.IsModelImageType(file.MIMEType) {
		return media.Library{}, errors.New("the handoff attachment must be an image")
	}
	return library, nil
}

// prepareNoteHandoff confirms the current owner before the worker uses the saved input.
func (app *HTTP) prepareNoteHandoff(ctx context.Context, attempt ai.QueuedAttempt) error {
	_, err := app.notes.Find(ctx, attempt.Scope.User, attempt.Scope.Scope)
	if IsMissing(err) {
		return ai.ErrQueuedAgentState
	}
	return err
}

// approveNoteHandoff records the owned note reference and title at final output approval.
func (app *HTTP) approveNoteHandoff(ctx context.Context, identity ai.RunIdentity, _ ai.Result) (map[string]any, error) {
	note, err := app.notes.Find(ctx, identity.Scope.User, identity.Scope.Scope)
	if err != nil {
		return nil, err
	}
	return map[string]any{"noteId": note.ID, "title": note.Title}, nil
}

// handoffSource reads the owned note for both run admission and its read-only preview.
func (app *HTTP) handoffSource(ctx context.Context, owner, id, image string) (string, error) {
	if !db.ValidID(owner) || !db.ValidID(id) {
		return "", errors.New("Notes handoff requires a valid owner and note ID")
	}
	note, err := app.notes.Find(ctx, owner, id)
	if err != nil {
		return "", err
	}
	if image != "" {
		if _, err := app.handoffImageLibrary(ctx, note, image); err != nil {
			return "", err
		}
	}
	source, err := json.Marshal(handoffSnapshot{Title: note.Title, Body: note.Body, ImageID: image})
	return string(source), err
}

// PreviewNoteHandoff displays the prepared request only to the trusted local console.
func (app *HTTP) PreviewNoteHandoff(ctx context.Context, owner, id string) (map[string]any, error) {
	return app.PreviewNoteHandoffWithImage(ctx, owner, id, "")
}

// PreviewNoteHandoffWithImage includes a private note image in the trusted local preview.
func (app *HTTP) PreviewNoteHandoffWithImage(ctx context.Context, owner, id, image string) (map[string]any, error) {
	source, err := app.handoffSource(ctx, owner, id, image)
	if err != nil {
		return nil, err
	}
	scope := ai.ConversationScope{User: owner, Scope: id, Agent: noteHandoff}
	agent, err := app.noteHandoffAgent(scope)
	if err != nil {
		return nil, err
	}
	return app.conversations.PreviewRequest(ctx, agent, scope, source)
}

// NoteHandoff snapshots the authorized note for a direct run or holds its place in the durable queue.
func (app *HTTP) NoteHandoff(ctx context.Context, owner, id, queueKey string) (HandoffReceipt, error) {
	return app.NoteHandoffWithImage(ctx, owner, id, queueKey, "")
}

// NoteHandoffWithImage retains a scoped image reference for direct execution or queue recovery.
func (app *HTTP) NoteHandoffWithImage(ctx context.Context, owner, id, queueKey, image string) (HandoffReceipt, error) {
	source, err := app.handoffSource(ctx, owner, id, image)
	if err != nil {
		return HandoffReceipt{}, err
	}
	scope := ai.ConversationScope{User: owner, Scope: id, Agent: noteHandoff}
	agent, err := app.noteHandoffAgent(scope)
	if err != nil {
		return HandoffReceipt{}, err
	}
	if queueKey != "" {
		receipt, err := app.queuedAI.Submit(ctx, scope, "", source, queueKey)
		return HandoffReceipt{ConversationID: receipt.ConversationID, RequestID: receipt.RequestID, JobID: receipt.JobID}, err
	}
	result, err := app.conversations.Run(ctx, agent, scope, "", source)
	return HandoffReceipt{ConversationID: result.ConversationID, RequestID: result.RequestID, Text: result.Text, CreditCost: result.CreditCost}, err
}
