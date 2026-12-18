package notes

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/flows"
)

const notesWorkflowQueue = "notes-workflows"

// WithWorkflow installs the optional Notes preview before the server starts.
// The app returns a separate composition that shares services with the same host.
func (app *HTTP) WithWorkflow(source []byte) (*HTTP, error) {
	return app.withWorkflow(source, nil)
}

// WithWorkflowWebhooks enables durable webhook, form and schedule triggers for
// the configured source. The file also supplies the Notes preview graph.
func (app *HTTP) WithWorkflowWebhooks(source []byte, setting func(string) string) (*HTTP, error) {
	if setting == nil {
		return nil, fmt.Errorf("a webhook setting lookup is required")
	}
	return app.withWorkflow(source, setting)
}

// withWorkflow shares graph parsing and block declarations across both modes.
func (app *HTTP) withWorkflow(source []byte, setting func(string) string) (*HTTP, error) {
	definition, err := decodeWorkflow(source)
	if err != nil {
		return nil, err
	}
	return app.withWorkflows(context.Background(), []flows.Definition{definition}, &definition, setting, nil)
}

// withWorkflows checks the selected preview and registers the full catalogue for durable roles.
func (app *HTTP) withWorkflows(ctx context.Context, definitions []flows.Definition, preview *flows.Definition, setting func(string) string, files *flows.FileDefinitionStore) (*HTTP, error) {
	byKey := make(map[string]flows.Definition, len(definitions)*2)
	for _, definition := range definitions {
		for _, key := range []string{definition.ID, definition.Name} {
			if _, exists := byKey[key]; exists {
				return nil, fmt.Errorf("duplicate Notes workflow id or name %q", key)
			}
		}
		byKey[definition.ID], byKey[definition.Name] = definition, definition
	}
	compiler, err := flows.NewCompiler(
		flows.Block{
			Type: "notes.normalise", Name: "Normalise note", Inputs: requiredString("body"), Outputs: requiredString("body"),
			Run: normalizeNoteBody,
		},
		flows.Block{
			Type: "notes.summary", Name: "Summarise note", Inputs: requiredString("body"), Outputs: requiredString("summary"),
			Run: app.summarizeWorkflowNote,
		},
		flows.Block{
			Type: "notes.record", Name: "Record note result", Inputs: requiredString("label"), Outputs: requiredString("saved"),
			Run: recordPreviewLabel,
		},
		flows.AgentRunBlock(app.conversations, app.bindWorkflowAgent),
	)
	if err != nil {
		return nil, err
	}
	configured := *app
	configured.flow = nil
	if preview != nil {
		configured.flow, err = compiler.Compile(*preview)
		if err != nil {
			return nil, err
		}
	}
	if setting != nil {
		worker, err := flows.NewDurable(app.pool, compiler, flows.DurableOptions{
			Queue:          notesWorkflowQueue,
			ScheduledFlows: definitions,
			ResolveFlow: func(_ context.Context, key string) (flows.Definition, error) {
				if files != nil {
					stored, err := findWorkflowFile(*files, key)
					if err != nil {
						return flows.Definition{}, err
					}
					return stored.Graph, nil
				}
				if definition, ok := byKey[key]; ok {
					return definition, nil
				}
				return flows.Definition{}, fmt.Errorf("unknown Notes workflow")
			},
		})
		if err != nil {
			return nil, err
		}
		for _, definition := range definitions {
			if err := worker.CheckDefinition(ctx, definition); err != nil {
				return nil, fmt.Errorf("Notes workflow %q: %w", definition.Name, err)
			}
		}
		configured.webhooks, configured.flowSetting = worker, setting
		configured.workflowFiles = files
	}
	return &configured, nil
}

// bindWorkflowAgent exposes file-defined workflow agents and the Notes text-only tool registry.
func (app *HTTP) bindWorkflowAgent(ctx context.Context, name string, values flows.Values) (ai.Agent, error) {
	if app.agent == nil {
		return ai.Agent{}, fmt.Errorf("the Notes agent provider is unavailable")
	}
	tool := NoteWordCountTool()
	files := ai.NewFileAgentStore("db3/agents")
	return files.BindAgent(ctx, name, nil, app.agent.Provider, app.agent.Model, values,
		map[string]ai.Tool{tool.Name: tool})
}

// RunWorkflowWorker keeps the app's schedules and processes committed workflows.
func (app *HTTP) RunWorkflowWorker(ctx context.Context, environment map[string]string) error {
	if app.webhooks == nil {
		return nil
	}
	return app.webhooks.RunLocalWorker(ctx, environment)
}

// requiredString declares the named portable field used by the Notes preview.
func requiredString(name string) flows.Fields {
	return flows.Fields{name: {Type: "string", Required: true}}
}

// normalizeNoteBody prepares stored note content for the following steps.
func normalizeNoteBody(_ context.Context, input, _ flows.Values) (flows.BlockResult, error) {
	return flows.BlockResult{Output: flows.Values{"body": strings.TrimSpace(input["body"].(string))}}, nil
}

// summarizeWorkflowNote calls the existing Notes provider on the authorized
// body. The graph receives a reviewable failure without provider diagnostics.
func (app *HTTP) summarizeWorkflowNote(ctx context.Context, input, _ flows.Values) (flows.BlockResult, error) {
	if app.agent != nil {
		result, err := app.agent.Run(ctx, input["body"].(string))
		if err == nil {
			return flows.BlockResult{Output: flows.Values{"summary": result.Text}}, nil
		}
	}
	return flows.BlockResult{}, &flows.StepError{Message: "Provider unavailable."}
}

// recordPreviewLabel returns a label for the preview without writing a record.
func recordPreviewLabel(_ context.Context, input, _ flows.Values) (flows.BlockResult, error) {
	return flows.BlockResult{Output: flows.Values{"saved": input["label"]}}, nil
}

// previewWorkflow executes against the owned, persisted note. Preview never
// accepts a user identifier or note body from the request.
func (app *HTTP) previewWorkflow(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	var input *struct {
		Visibility string `json:"visibility"`
	}
	if !decode(w, request, &input) {
		return
	}
	if input == nil {
		writeError(w, http.StatusBadRequest, "invalid_json")
		return
	}
	values := flows.Values{"body": note.Body}
	switch input.Visibility {
	case "":
	case "private", "summary":
		values["visibility"] = input.Visibility
	default:
		writeError(w, http.StatusBadRequest, "Choose private or summary.")
		return
	}
	ctx, cancel := context.WithTimeout(request.Context(), 15*time.Second)
	defer cancel()
	result, err := app.flow.RunInline(ctx, values, nil)
	if err != nil {
		writeError(w, http.StatusBadGateway, "The note preview could not complete.")
		return
	}
	reply(w, http.StatusOK, map[string]flows.Values{"output": result.Output})
}
