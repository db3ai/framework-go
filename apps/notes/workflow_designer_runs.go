package notes

import (
	"database/sql"
	"errors"
	"net/http"
	"net/url"
	"strconv"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/server"
)

const workflowDesignerRuns = "/api/workflow-designer/runs"

// mountWorkflowRuns gives run history and execution the same administrator policy as source editing.
func (app *HTTP) mountWorkflowRuns(mux *http.ServeMux) {
	catalogueRuns := workflowDesignerCatalogue + "/{key}/runs"
	mux.HandleFunc("GET "+catalogueRuns, app.requireWorkflowAdministrator(app.workflowRuns))
	mux.HandleFunc("GET "+workflowDesignerRuns+"/{key}", app.requireWorkflowAdministrator(app.workflowRunDetails))
	for _, route := range []struct {
		pattern string
		handler http.HandlerFunc
	}{
		{"POST " + catalogueRuns, app.startWorkflowRun},
		{"POST " + workflowDesignerRuns + "/{key}/replay", app.replayWorkflowRun},
	} {
		bounded := server.WithBufferedJSONBodyLimit(route.handler, workflowDesignerLimit)
		mux.HandleFunc(route.pattern, app.requireWorkflowAdministrator(bounded.ServeHTTP))
	}
}

// workflowRuns lists the durable history by stable flow ID, even after a file is removed.
func (app *HTTP) workflowRuns(w http.ResponseWriter, request *http.Request) {
	key := request.PathValue("key")
	values, err := url.ParseQuery(request.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Check the workflow run filters.")
		return
	}
	for _, field := range []string{"status", "search", "page", "perPage"} {
		if len(values[field]) > 1 {
			writeError(w, http.StatusBadRequest, "Check the workflow run filters.")
			return
		}
	}
	query := flows.RunQuery{Status: values.Get("status"), Search: values.Get("search")}
	query.Page, err = workflowPageNumber(values.Get("page"), 1)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Check the workflow run filters.")
		return
	}
	query.PerPage, err = workflowPageNumber(values.Get("perPage"), 20)
	if err != nil || !db.ValidID(key) || !validWorkflowRunStatus(query.Status) {
		writeError(w, http.StatusBadRequest, "Check the workflow run filters.")
		return
	}
	page, err := app.webhooks.FindRuns(request.Context(), key, query)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, page)
}

// workflowPageNumber parses a positive page or page size.
func workflowPageNumber(value string, fallback int) (int, error) {
	if value == "" {
		return fallback, nil
	}
	number, err := strconv.ParseUint(value, 10, 31)
	if err != nil || number == 0 {
		return 0, errors.New("invalid page number")
	}
	return int(number), nil
}

// validWorkflowRunStatus keeps list filters within the shared run lifecycle.
func validWorkflowRunStatus(status string) bool {
	switch status {
	case "", "queued", "running", "completed", "failed":
		return true
	default:
		return false
	}
}

// workflowRunDetails reads the accepted graph, recorded attempts and timeline.
func (app *HTTP) workflowRunDetails(w http.ResponseWriter, request *http.Request) {
	key := request.PathValue("key")
	if !db.ValidID(key) {
		writeError(w, http.StatusNotFound, "Workflow run not found.")
		return
	}
	details, err := app.webhooks.RunDetails(request.Context(), key)
	if err != nil {
		writeWorkflowRunError(w, err)
		return
	}
	reply(w, http.StatusOK, details)
}

// startWorkflowRun validates and durably queues the saved workflow.
func (app *HTTP) startWorkflowRun(w http.ResponseWriter, request *http.Request) {
	var body *struct {
		Input flows.Values `json:"input"`
	}
	if !readJSON(w, request, &body, workflowDesignerLimit) || body == nil {
		writeError(w, http.StatusBadRequest, "Check the workflow run input.")
		return
	}
	source, err := findWorkflowFile(*app.workflowFiles, request.PathValue("key"))
	if err != nil {
		writeWorkflowDesignerError(w, err)
		return
	}
	id, err := app.webhooks.StartStored(request.Context(), source, body.Input)
	if err != nil {
		writeWorkflowRunError(w, err)
		return
	}
	app.replyAcceptedWorkflow(w, request, id)
}

// replayWorkflowRun selects the original snapshot or the file with the same stable flow ID.
func (app *HTTP) replayWorkflowRun(w http.ResponseWriter, request *http.Request) {
	key := request.PathValue("key")
	if !db.ValidID(key) {
		writeError(w, http.StatusNotFound, "Workflow run not found.")
		return
	}
	var body *struct {
		Definition string       `json:"definition"`
		Input      flows.Values `json:"input"`
	}
	if !readJSON(w, request, &body, workflowDesignerLimit) || body == nil ||
		(body.Definition != "original" && body.Definition != "latest") {
		writeError(w, http.StatusBadRequest, "Choose the original or latest workflow definition.")
		return
	}
	options := flows.ReplayOptions{Input: body.Input}
	if body.Definition == "latest" {
		history, err := app.webhooks.RunDetails(request.Context(), key)
		if err != nil {
			writeWorkflowRunError(w, err)
			return
		}
		options.LatestStored, err = app.workflowFiles.Read(history.Run.FlowID)
		if err != nil {
			report(w, err)
			return
		}
		if options.LatestStored == nil {
			writeError(w, http.StatusNotFound, "Workflow not found.")
			return
		}
	}
	id, err := app.webhooks.Replay(request.Context(), key, options)
	if err != nil {
		writeWorkflowRunError(w, err)
		return
	}
	app.replyAcceptedWorkflow(w, request, id)
}

// replyAcceptedWorkflow returns the durable receipt using the shared editor shape.
func (app *HTTP) replyAcceptedWorkflow(w http.ResponseWriter, request *http.Request, id string) {
	details, err := app.webhooks.RunDetails(request.Context(), id)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusAccepted, map[string]flows.RunRecord{"run": details.Run})
}

// writeWorkflowRunError returns actionable lifecycle errors without disclosing infrastructure details.
func writeWorkflowRunError(w http.ResponseWriter, err error) {
	var badInput flows.RunInputError
	switch {
	case errors.Is(err, sql.ErrNoRows):
		writeError(w, http.StatusNotFound, "Workflow run not found.")
	case errors.As(err, &badInput):
		writeError(w, http.StatusUnprocessableEntity, "Check the workflow run input.")
	default:
		writeWorkflowDesignerError(w, err)
	}
}
