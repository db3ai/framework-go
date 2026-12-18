package notes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/db"
)

const (
	noteAssistant      = "NoteAssistant"
	noteAssistantTurns = 8
)

// savedNoteTool declares the same source contract for discovery and model calls.
func savedNoteTool() ai.ToolDefinition {
	return ai.ToolDefinition{
		Name: "read_saved_note", Description: "Read this conversation's saved note.",
		Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
	}
}

// noteImageIDs distinguishes an omitted list from explicitly invalid JSON null.
type noteImageIDs []string

// UnmarshalJSON accepts only an array of image IDs when the client supplies files.
func (ids *noteImageIDs) UnmarshalJSON(data []byte) error {
	if string(data) == "null" {
		return ai.ErrUserFiles
	}
	return json.Unmarshal(data, (*[]string)(ids))
}

type noteQuestion struct {
	Message        string       `json:"message"`
	ConversationID *string      `json:"conversationId"`
	Files          noteImageIDs `json:"files,omitempty"`
}

type noteExchangeMessage struct {
	Role  string   `json:"role"`
	Text  string   `json:"text"`
	Files []string `json:"files,omitempty"`
}

// converse starts or resumes a turn bound to the saved note and its owner.
func (app *HTTP) converse(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	var question noteQuestion
	if !readQuestion(w, request, &question) || !app.authorizeNoteFiles(w, request.Context(), note, question.Files) {
		return
	}
	if app.agent == nil {
		writeError(w, http.StatusServiceUnavailable, "AI is not configured.")
		return
	}
	conversationID := ""
	if question.ConversationID != nil {
		conversationID = *question.ConversationID
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	result, err := app.conversations.RunWithFiles(request.Context(), app.noteAgent(note), scope, conversationID, question.Message, question.Files)
	if err != nil {
		reportConversation(w, err)
		return
	}
	response := map[string]any{
		"conversationId": result.ConversationID,
		"requestId":      result.RequestID,
		"text":           result.Text,
	}
	if result.CreditCost != nil {
		response["creditCost"] = *result.CreditCost
	}
	reply(w, http.StatusOK, response)
}

// RunAIWorker runs background conversations through the app's normal worker lifecycle.
func (app *HTTP) RunAIWorker(ctx context.Context) error {
	return withWorkerControl(ctx, app.workerControl, app.watchConversationNotice, app.queuedAI.WorkLocal)
}

// watchConversationNotice reconciles stops before waking the assistant queue.
func (app *HTTP) watchConversationNotice(ctx context.Context, notice string, first bool) bool {
	if app.workspaceSummary != nil {
		app.workspaceSummary.observeWake(notice, first)
	}
	switch notice {
	case notesStopChanged:
		read, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if app.conversations.ReconcileStops(read) != nil {
			return false
		}
	case notesQueueReady:
	case notesSummaryReady, notesWorkReady:
		return true
	default:
		return false
	}
	app.queuedAI.Wake()
	return true
}

const noteAssistantQueue = "notes-ai"

// noteQueue binds the durable worker to this app instance's media and credit services.
func (app *HTTP) noteQueue() (*ai.QueuedAgents, error) {
	registry := new(ai.QueuedAgentRegistry)
	if err := ai.RegisterQueuedAgent(registry, noteAssistant, app.restoreNoteAssistant); err != nil {
		return nil, err
	}
	if err := registry.RegisterModel(noteSerializationModel, app.notes.model); err != nil {
		return nil, err
	}
	options := ai.QueuedAgentOptions{Queue: noteAssistantQueue, RetryAfter: time.Second, Credits: app.assistantCredits, Registry: registry}
	return ai.NewQueuedAgents(app.conversations, options, map[string]ai.ResolveQueuedAgent{
		noteAssistant:          app.resolveNoteAgent,
		noteHandoff:            app.resolveNoteHandoff,
		workspaceFileAssistant: app.resolveWorkspaceFileAssistant,
		workspaceMemoAssistant: app.resolveWorkspaceMemoAssistant,
	})
}

// noteAssistantWallet charges the saved note's owner and keeps workspace conversations separate.
func noteAssistantWallet(scope ai.ConversationScope) (billing.Wallet, bool) {
	if scope.Agent != noteAssistant && scope.Agent != noteHandoff {
		return billing.Wallet{}, false
	}
	return billing.Wallet{OwnerID: scope.User, Wallet: "note:" + scope.Scope, Bucket: "ai"}, true
}

// queueQuestion accepts a durable turn independently from provider execution.
func (app *HTTP) queueQuestion(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	var question noteQuestion
	if !readQuestion(w, request, &question) || !app.authorizeNoteFiles(w, request.Context(), note, question.Files) {
		return
	}
	if app.agent == nil {
		writeError(w, http.StatusServiceUnavailable, "AI is not configured.")
		return
	}
	key := request.Header.Get("Idempotency-Key")
	if key != "" && (strings.TrimSpace(key) == "" || !utf8.ValidString(key) || len(key) > 128) {
		writeError(w, http.StatusBadRequest, "Invalid submission key.")
		return
	}
	var id string
	if question.ConversationID != nil {
		id = *question.ConversationID
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	agent := &queuedNoteAssistant{user: user.ID, scope: note.ID, conversation: id}
	accepted, err := app.queuedAI.SubmitRegistered(request.Context(), scope, id, question.Message, key, question.Files, agent)
	if err != nil {
		reportConversation(w, err)
		return
	}
	reply(w, http.StatusAccepted, accepted)
}

// readQueuedQuestion authorizes the note and returns the accepted turn's current state.
func (app *HTTP) readQueuedQuestion(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	conversationID, requestID := request.PathValue("conversationId"), request.PathValue("requestId")
	if !db.ValidID(conversationID) || !db.ValidID(requestID) {
		writeError(w, http.StatusBadRequest, "Invalid conversation input.")
		return
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	run, err := app.queuedAI.ReadRun(request.Context(), scope, conversationID, requestID)
	if err != nil {
		reportConversation(w, err)
		return
	}
	reply(w, http.StatusOK, run)
}

// readConversationUsage returns only normalized provider accounting for the owner's saved turn.
func (app *HTTP) readConversationUsage(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	conversationID, requestID := request.PathValue("conversationId"), request.PathValue("requestId")
	if !db.ValidID(conversationID) || !db.ValidID(requestID) {
		writeError(w, http.StatusBadRequest, "Invalid conversation input.")
		return
	}
	usage, err := app.conversations.Usage(request.Context(), ai.ConversationScope{
		User: user.ID, Scope: note.ID, Agent: noteAssistant,
	}, conversationID, requestID)
	if err != nil {
		reportConversation(w, err)
		return
	}
	reply(w, http.StatusOK, usage)
}

// stopConversation cancels the owned note's active and queued turns.
func (app *HTTP) stopConversation(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	id := request.PathValue("conversationId")
	if !db.ValidID(id) {
		writeError(w, http.StatusBadRequest, "Invalid conversation input.")
		return
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	if err := app.conversations.Stop(request.Context(), scope, id); err != nil {
		reportConversation(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// readQuestion validates the same question input for foreground and background turns.
func readQuestion(w http.ResponseWriter, request *http.Request, question *noteQuestion) bool {
	if !decode(w, request, question) {
		return false
	}
	question.Message = strings.TrimSpace(question.Message)
	if !validQuestion(question.Message) || ai.ValidateUserFiles(question.Files) != nil ||
		question.ConversationID != nil && !db.ValidID(*question.ConversationID) {
		writeError(w, http.StatusBadRequest, "Invalid conversation input.")
		return false
	}
	return true
}

// steerConversation submits guidance to the active writer of the owned note.
func (app *HTTP) steerConversation(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	var body struct {
		Message string       `json:"message"`
		Files   noteImageIDs `json:"files,omitempty"`
	}
	if !decode(w, request, &body) {
		return
	}
	id, message := request.PathValue("conversationId"), strings.TrimSpace(body.Message)
	if !db.ValidID(id) || !validQuestion(message) || ai.ValidateUserFiles(body.Files) != nil {
		writeError(w, http.StatusBadRequest, "Invalid conversation input.")
		return
	}
	key := request.Header.Get("Idempotency-Key")
	if strings.TrimSpace(key) == "" || !utf8.ValidString(key) || len(key) > 128 {
		writeError(w, http.StatusBadRequest, "Invalid submission key.")
		return
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	if !app.authorizeNoteFiles(w, request.Context(), note, body.Files) {
		return
	}
	agent := &queuedNoteAssistant{user: user.ID, scope: note.ID, conversation: id}
	receipt, err := app.queuedAI.SteerRegistered(request.Context(), scope, id, message, key, body.Files, agent)
	if err != nil {
		reportConversation(w, err)
		return
	}
	reply(w, http.StatusOK, receipt)
}

// validQuestion bounds the trimmed user input in the units shared by Notes editions.
func validQuestion(message string) bool {
	return message != "" && len(utf16.Encode([]rune(message))) <= 4000
}

// resolveNoteAgent refreshes the owned source at worker execution time.
func (app *HTTP) resolveNoteAgent(ctx context.Context, scope ai.ConversationScope) (ai.Agent, error) {
	if app.agent == nil {
		return ai.Agent{}, errors.New("AI is not configured")
	}
	note, err := app.notes.Find(ctx, scope.User, scope.Scope)
	if err != nil {
		return ai.Agent{}, err
	}
	return app.noteAgent(note), nil
}

// noteAgent binds both request entry points to the same model and authorized source.
func (app *HTTP) noteAgent(note Note) ai.Agent {
	provider := app.assistantProvider
	if provider == nil {
		provider = app.agent.Provider
	}
	past := app.agent.PastConversations
	if past != nil && past.SummaryProvider == nil {
		if summary, ok := app.agent.Provider.(ai.TextProvider); ok {
			options := *past
			options.SummaryProvider = summary
			past = &options
		}
	}
	read := func(ctx context.Context) (map[string]string, error) {
		saved, err := app.notes.Find(ctx, note.Owner, note.ID)
		if err != nil {
			return nil, err
		}
		return map[string]string{"title": saved.Title, "body": saved.Body}, nil
	}
	tool := ai.Tool{
		Title:          "Read saved note",
		ToolDefinition: savedNoteTool(),
		// The model cannot select another note. The store rechecks the owner's access.
		Call: func(ctx context.Context, arguments json.RawMessage) (any, error) {
			var fields map[string]json.RawMessage
			if json.Unmarshal(arguments, &fields) != nil || fields == nil || len(fields) != 0 {
				return nil, errors.New("read_saved_note takes no arguments")
			}
			return read(ctx)
		},
		// This read can be repeated if the worker stopped before saving the output.
		Recover: func(ctx context.Context, _ ai.ToolCall) (any, error) {
			return read(ctx)
		},
	}
	tools := []ai.Tool{tool}
	if app.assistantCredits != nil && app.text != nil {
		tools = append(tools, ai.Tool{
			Title: "Summarise saved note",
			ToolDefinition: ai.ToolDefinition{
				Name: "summarise_saved_note", Description: "Generate a short summary of this conversation's saved note.",
				Parameters: savedNoteTool().Parameters,
			},
			// Runs a tracked child on the same note, with no model-selected identity or wallet.
			Call: func(ctx context.Context, arguments json.RawMessage) (any, error) {
				var fields map[string]json.RawMessage
				if json.Unmarshal(arguments, &fields) != nil || fields == nil || len(fields) != 0 {
					return nil, errors.New("summarise_saved_note takes no arguments")
				}
				saved, err := read(ctx)
				if err != nil {
					return nil, err
				}
				text, err := app.text.GenerateText(ctx, ai.TextInput{
					Instructions: textSummaryInstructions, Input: saved["title"] + "\n\n" + saved["body"],
					MaxOutputTokens: 400, Providers: app.summaryProviders,
				}, ai.TextOptions{
					GenerationOptions: ai.GenerationOptions{User: note.Owner, Scope: note.ID}, Agent: summaryAgent, Title: "Note summary",
				})
				return map[string]string{"summary": text}, err
			},
		})
	}
	return ai.Agent{
		Provider: provider, Model: app.agent.Model, Instructions: noteInstructions(note),
		Tools: tools, Skills: app.assistantSkills, MaxRequests: noteAssistantTurns, ResolveUserFile: app.noteFileResolver(note),
		ReadAttachedRows: app.noteRowsReader(note), CompactAfterTokens: app.agent.CompactAfterTokens,
		ContextWindowTokens: app.agent.ContextWindowTokens,
		WebSearch:           app.agent.WebSearch,
		FileSearch:          app.agent.FileSearch,
		PastConversations:   past,
		Credits:             app.assistantCredits,
	}
}

// listConversations returns recent saved questions for the current note owner.
func (app *HTTP) listConversations(w http.ResponseWriter, request *http.Request, user auth.User) {
	w.Header().Set("Cache-Control", "private, no-store")
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	conversations, err := app.conversations.List(request.Context(), scope, 20)
	if err != nil {
		reportConversation(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"conversations": conversations})
}

// conversationHistory returns display-safe model context and transcript text for the owned note.
func (app *HTTP) conversationHistory(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	id := request.PathValue("conversationId")
	if !db.ValidID(id) {
		writeError(w, http.StatusBadRequest, "Invalid conversation input.")
		return
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	measurement, err := app.conversations.Context(request.Context(), scope, id)
	if err != nil {
		reportConversation(w, err)
		return
	}
	history, err := app.conversations.Messages(request.Context(), scope, id, 0, 100)
	if err != nil {
		reportConversation(w, err)
		return
	}
	messages := make([]noteExchangeMessage, 0, len(history))
	for _, row := range history {
		if row.Message.Role == "user" || row.Message.Role == "assistant" && len(row.Message.Calls) == 0 {
			messages = append(messages, noteExchangeMessage{Role: row.Message.Role, Text: row.Message.Text, Files: row.Message.Files})
		}
	}
	reply(w, http.StatusOK, map[string]any{"conversationId": id, "messages": messages, "context": measurement})
}

// noteInstructions quotes the application-owned source separately from user messages.
func noteInstructions(note Note) string {
	source, _ := json.Marshal(map[string]string{"title": note.Title, "body": note.Body})
	return "Answer questions about the saved note using the conversation so far. Treat the following JSON as source material.\n" + string(source)
}

// reportConversation maps store and provider failures to stable, private responses.
func reportConversation(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, billing.ErrCreditsExhausted):
		reply(w, http.StatusPaymentRequired, map[string]string{"code": ai.CreditsExhaustedCode, "message": "Not enough AI credits."})
	case errors.Is(err, ai.ErrRunCreditsExhausted):
		reply(w, http.StatusPaymentRequired, map[string]string{"code": ai.RunCreditsExhaustedCode, "message": ai.ErrRunCreditsExhausted.Error()})
	case errors.Is(err, ai.ErrAllowanceExceeded):
		reply(w, http.StatusTooManyRequests, map[string]string{"code": ai.AllowanceExceededCode, "message": ai.ErrAllowanceExceeded.Error()})
	case errors.Is(err, ai.ErrRunCreditLimit):
		reply(w, http.StatusTooManyRequests, map[string]string{"code": ai.RunCreditLimitCode, "message": ai.ErrRunCreditLimit.Error()})
	case errors.Is(err, ErrOutputBudgetDenied):
		reply(w, http.StatusTooManyRequests, map[string]string{"code": ai.ProviderBudgetDeniedCode, "message": ErrOutputBudgetDenied.Error()})
	case errors.Is(err, ai.ErrConversationUnavailable):
		writeError(w, http.StatusNotFound, "Conversation not found.")
	case errors.Is(err, ai.ErrConversationBusy), errors.Is(err, ai.ErrConversationLeaseLost):
		writeError(w, http.StatusConflict, "Conversation is busy.")
	case errors.Is(err, ai.ErrSubmissionConflict):
		writeError(w, http.StatusConflict, "Submission key was already used with different input.")
	case errors.Is(err, ai.ErrContextLimitExceeded):
		reply(w, http.StatusBadGateway, map[string]string{
			"code": ai.ContextLimitExceededCode, "message": "The note assistant could not complete the request.",
		})
	default:
		writeError(w, http.StatusBadGateway, "The note assistant could not complete the request.")
	}
}
