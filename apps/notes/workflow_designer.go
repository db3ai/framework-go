package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/server"
)

const workflowDesignerCatalogue = "/api/workflow-designer/flows"
const workflowDesignerLimit = 260 << 10

var workflowRevision = regexp.MustCompile(`^[0-9a-f]{64}$`)

// workflowDesignerAssets is the shared editor build included with all Notes hosts.
type workflowDesignerAssets struct {
	Page   string `json:"page"`
	Style  string `json:"style"`
	Script string `json:"script"`
}

// workflowEditor binds a verified administrator to the embedded editor assets.
type workflowEditor struct {
	administrator *OnlineApps
	assets        workflowDesignerAssets
}

// ConfigureWorkflowDesigner enables the editor for the already-provisioned administrator.
func (app *HTTP) ConfigureWorkflowDesigner(ctx context.Context, id, email string) error {
	if strings.TrimSpace(id) == "" || app.workflowFiles == nil {
		return nil
	}
	policy, err := app.OnlineApps(ctx, id, email)
	if err != nil {
		return err
	}
	source, err := browserFiles.ReadFile("web/notes/workflow-designer-assets.json")
	if err != nil {
		return err
	}
	var assets workflowDesignerAssets
	if err := json.Unmarshal(source, &assets); err != nil {
		return err
	}
	app.workflowEditor = &workflowEditor{administrator: policy, assets: assets}
	return nil
}

// mountWorkflowDesigner gives the browser and JSON routes the same recent-session policy.
func (app *HTTP) mountWorkflowDesigner(mux *http.ServeMux) {
	if app.workflowEditor == nil {
		return
	}
	assets := app.workflowEditor.assets
	mux.HandleFunc("GET /notes/workflows", app.requireWorkflowAdministrator(serveWorkflowAsset("text/html", assets.Page, true)))
	mux.HandleFunc("GET /assets/notes-workflows/editor.css", app.requireWorkflowAdministrator(serveWorkflowAsset("text/css", assets.Style, false)))
	mux.HandleFunc("GET /assets/notes-workflows/editor.mjs", app.requireWorkflowAdministrator(serveWorkflowAsset("text/javascript", assets.Script, false)))
	mux.HandleFunc("GET "+workflowDesignerCatalogue, app.requireWorkflowAdministrator(app.workflowCatalogue))
	mux.HandleFunc("GET "+workflowDesignerCatalogue+"/{key}", app.requireWorkflowAdministrator(app.workflowDefinition))
	save := server.WithBufferedJSONBodyLimit(http.HandlerFunc(app.saveWorkflowDefinition), workflowDesignerLimit)
	mux.HandleFunc("PUT "+workflowDesignerCatalogue+"/{key}", app.requireWorkflowAdministrator(save.ServeHTTP))
	app.mountWorkflowRuns(mux)
}

// serveWorkflowAsset delivers an exact embedded resource under the administrator route.
func serveWorkflowAsset(contentType, contents string, page bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType+"; charset=utf-8")
		if page {
			w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'")
		}
		_, _ = w.Write([]byte(contents))
	}
}

// requireWorkflowAdministrator authenticates the viewer before files or request bodies are read.
func (app *HTTP) requireWorkflowAdministrator(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, request *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		cookie, err := request.Cookie(sessionCookie)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "Please sign in.")
			return
		}
		user, err := app.users.AuthenticateRecent(request.Context(), cookie.Value, adminSessionAge)
		if errors.Is(err, auth.ErrSessionStale) || err == nil && !app.workflowEditor.administrator.allows(user) {
			writeError(w, http.StatusForbidden, "Workflow editing requires the configured administrator and a recent sign-in.")
			return
		}
		if err != nil {
			report(w, err)
			return
		}
		handler(w, request)
	}
}

// workflowCatalogue projects the current source files and the running worker's block contracts.
func (app *HTTP) workflowCatalogue(w http.ResponseWriter, _ *http.Request) {
	records, err := app.workflowFiles.List()
	if err != nil {
		report(w, err)
		return
	}
	summaries := make([]map[string]any, 0, len(records))
	for _, record := range records {
		graph := record.Graph
		inputs := graph.Inputs
		if inputs == nil {
			inputs = flows.Fields{}
		}
		outputs := make(flows.Fields, len(graph.Outputs))
		for name, value := range graph.Outputs {
			outputs[name] = value.Field
		}
		summary := map[string]any{
			"id": graph.ID, "name": graph.Name, "path": record.Path, "revision": record.Revision,
			"inputs": inputs, "outputs": outputs,
		}
		if graph.Title != "" {
			summary["title"] = graph.Title
		}
		if graph.Description != "" {
			summary["description"] = graph.Description
		}
		summaries = append(summaries, summary)
	}
	reply(w, http.StatusOK, map[string]any{"flows": summaries, "blocks": app.webhooks.BlockMetadata()})
}

// workflowDefinition loads and checks the actual source known to durable workflows.
func (app *HTTP) workflowDefinition(w http.ResponseWriter, request *http.Request) {
	record, err := findWorkflowFile(*app.workflowFiles, request.PathValue("key"))
	if err == nil {
		err = app.webhooks.CheckDefinition(request.Context(), record.Graph)
	}
	if err != nil {
		writeWorkflowDesignerError(w, err)
		return
	}
	reply(w, http.StatusOK, record)
}

// saveWorkflowDefinition compiles the draft then writes it against the author's loaded revision.
func (app *HTTP) saveWorkflowDefinition(w http.ResponseWriter, request *http.Request) {
	var body *struct {
		Definition       json.RawMessage `json:"definition"`
		ExpectedRevision *string         `json:"expectedRevision"`
	}
	if !readJSON(w, request, &body, workflowDesignerLimit) || body == nil ||
		body.ExpectedRevision != nil && !workflowRevision.MatchString(*body.ExpectedRevision) {
		writeError(w, http.StatusBadRequest, "Check the workflow ID, revision and submitted definition.")
		return
	}
	draft, err := decodeWorkflow(body.Definition)
	if err != nil || draft.ID != request.PathValue("key") || draft.SchemaVersion != 2 || draft.Steps == nil || draft.Inputs == nil || draft.Edges == nil {
		writeError(w, http.StatusBadRequest, "Check the workflow ID, revision and submitted definition.")
		return
	}
	if err := app.webhooks.CheckDefinition(request.Context(), draft); err != nil {
		writeWorkflowDesignerError(w, err)
		return
	}
	options := flows.DefinitionWriteOptions{CreateOnly: body.ExpectedRevision == nil, UniqueName: true}
	if body.ExpectedRevision != nil {
		options.ExpectedRevision = *body.ExpectedRevision
	}
	saved, err := app.workflowFiles.Write(body.Definition, options)
	if err != nil {
		writeWorkflowDesignerError(w, err)
		return
	}
	reply(w, http.StatusOK, saved)
}

// writeWorkflowDesignerError maps reviewable problems while keeping storage failures private.
func writeWorkflowDesignerError(w http.ResponseWriter, err error) {
	var invalid *flows.DefinitionError
	switch {
	case errors.Is(err, sql.ErrNoRows):
		writeError(w, http.StatusNotFound, "Workflow not found.")
	case errors.Is(err, flows.ErrDefinitionConflict):
		reply(w, http.StatusConflict, map[string]string{
			"error": "definition_conflict", "message": "Workflow source changed. Reopen the flow before saving.",
		})
	case errors.As(err, &invalid):
		issues := make([]map[string]string, 0, len(invalid.Issues))
		for _, issue := range invalid.Issues {
			issues = append(issues, map[string]string{"path": issue.Path, "message": issue.Message})
		}
		reply(w, http.StatusUnprocessableEntity, map[string]any{
			"error": "invalid_definition", "message": "Check the workflow definition.", "issues": issues,
		})
	default:
		report(w, err)
	}
}
