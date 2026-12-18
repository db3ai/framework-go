package notes

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
)

// conversationSnapshot exposes the framework's safe recent history and cursor on the owned note.
func (app *HTTP) conversationSnapshot(w http.ResponseWriter, request *http.Request, user auth.User) {
	w.Header().Set("Cache-Control", "private, no-store")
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
	page, valid := noteConversationPage(request)
	if !valid {
		writeError(w, http.StatusBadRequest, "Invalid conversation history page.")
		return
	}
	scope := ai.ConversationScope{User: user.ID, Scope: note.ID, Agent: noteAssistant}
	snapshot, err := app.conversations.Snapshot(request.Context(), scope, id, page)
	if err != nil {
		reportConversation(w, err)
		return
	}
	reply(w, http.StatusOK, snapshot)
}

// noteConversationPage checks before/limit in the shared safe-integer range.
func noteConversationPage(request *http.Request) (ai.ConversationPage, bool) {
	values := request.URL.Query()
	if len(values["view"]) > 1 || len(values["before"]) > 1 || len(values["limit"]) > 1 {
		return ai.ConversationPage{}, false
	}
	view := ai.ConversationView(values.Get("view"))
	if view == "" {
		view = ai.ConversationTranscript
	}
	if view != ai.ConversationTranscript && view != ai.ConversationStatus {
		return ai.ConversationPage{}, false
	}
	page := ai.ConversationPage{View: view}
	if values.Has("before") {
		sequence, err := strconv.ParseUint(values.Get("before"), 10, 53)
		if err != nil {
			return ai.ConversationPage{}, false
		}
		page.Before = &sequence
	}
	if page.Before == nil && strings.HasSuffix(request.URL.Path, "/history") {
		return ai.ConversationPage{}, false
	}
	if values.Has("limit") {
		limit, err := strconv.ParseUint(values.Get("limit"), 10, 53)
		if err != nil || limit == 0 {
			return ai.ConversationPage{}, false
		}
		page.Limit = int(min(limit, 100))
	}
	return page, true
}
