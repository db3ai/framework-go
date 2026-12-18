package notes

import (
	"context"
	"errors"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/db"
)

type queuedNoteAssistant struct {
	app          *HTTP
	user         string
	scope        string
	conversation string
	note         *db.Record
}

// restoreNoteAssistant reconstructs the app-owned request using its registered Note reference.
func (app *HTTP) restoreNoteAssistant(state any) (*queuedNoteAssistant, error) {
	object, _ := state.(map[string]any)
	user, _ := object["user"].(string)
	scope, _ := object["scope"].(string)
	rawConversation, found := object["conversationId"]
	conversation, _ := rawConversation.(string)
	if !found || !db.ValidID(user) || !db.ValidID(scope) || object["chargeCredits"] != true ||
		(rawConversation != nil && !db.ValidID(conversation)) {
		return nil, ai.ErrQueuedAgentState
	}
	var note *db.Record
	if rawNote, found := object["note"]; found {
		note, _ = rawNote.(*db.Record)
		if note == nil {
			return nil, ai.ErrQueuedAgentState
		}
	}
	return &queuedNoteAssistant{app: app, user: user, scope: scope, conversation: conversation, note: note}, nil
}

// ConstructorState saves the exact identities and any explicit Note reference before dispatch.
func (assistant *queuedNoteAssistant) ConstructorState() (any, error) {
	var conversation any
	if assistant.conversation != "" {
		conversation = assistant.conversation
	}
	state := map[string]any{
		"user": assistant.user, "scope": assistant.scope, "conversationId": conversation,
		"chargeCredits": true,
	}
	if assistant.note != nil {
		state["note"] = assistant.note
	}
	return state, nil
}

// Resolve verifies the saved actor, conversation and currently restored row before binding tools.
func (assistant *queuedNoteAssistant) Resolve(ctx context.Context, binding ai.QueuedAgentBinding) (ai.Agent, error) {
	if assistant.app.agent == nil {
		return ai.Agent{}, errors.New("AI is not configured")
	}
	if assistant.user != binding.Scope.User || assistant.scope != binding.Scope.Scope ||
		(assistant.conversation != "" && assistant.conversation != binding.ConversationID) {
		return ai.Agent{}, ai.ErrQueuedAgentState
	}
	if assistant.note == nil {
		return assistant.app.resolveNoteAgent(ctx, binding.Scope)
	}
	owner, _ := assistant.note.Value("owner")
	if assistant.note.Key() != binding.Scope.Scope || owner != binding.Scope.User {
		return ai.Agent{}, ai.ErrQueuedAgentState
	}
	note, err := projectNote(assistant.note)
	if err != nil {
		return ai.Agent{}, err
	}
	return assistant.app.noteAgent(note), nil
}
