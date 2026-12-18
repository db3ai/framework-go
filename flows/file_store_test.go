package flows_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/db3ai/framework-go/flows"
)

// flowFileRequest carries one portable store operation from the shared fixture.
type flowFileRequest struct {
	Operation  string          `json:"operation"`
	Directory  string          `json:"directory"`
	ID         string          `json:"id"`
	Definition json.RawMessage `json:"definition"`
	Path       string          `json:"path"`
	Revision   string          `json:"revision"`
	CreateOnly bool            `json:"createOnly"`
}

// TestWorkflowFileProbe observes the public store in source and generated consumers.
func TestWorkflowFileProbe(t *testing.T) {
	source, enabled := os.LookupEnv("DB3_FLOW_FILE_PROBE")
	if !enabled {
		t.Skip("uses the shared workflow file fixture")
	}
	var request flowFileRequest
	if err := json.Unmarshal([]byte(source), &request); err != nil {
		t.Fatal(err)
	}
	value, err := runFlowFileRequest(request)
	result := map[string]any{"value": value}
	switch {
	case errors.Is(err, flows.ErrDefinitionConflict):
		result = map[string]any{"error": "conflict"}
	case err != nil:
		result = map[string]any{"error": "invalid"}
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("DB3_FLOW_FILE %s\n", encoded)
}

// runFlowFileRequest dispatches one read, list or revision-checked write.
func runFlowFileRequest(request flowFileRequest) (any, error) {
	store := flows.NewFileDefinitionStore(request.Directory)
	switch request.Operation {
	case "read":
		return store.Read(request.ID)
	case "list":
		records, err := store.List()
		if err != nil {
			return nil, err
		}
		summaries := make([]map[string]string, 0, len(records))
		for _, record := range records {
			summaries = append(summaries, map[string]string{
				"id": record.Graph.ID, "name": record.Graph.Name, "path": record.Path, "revision": record.Revision,
			})
		}
		return summaries, nil
	case "write":
		return store.Write(request.Definition, flows.DefinitionWriteOptions{
			Path: request.Path, ExpectedRevision: request.Revision, CreateOnly: request.CreateOnly,
		})
	default:
		return nil, fmt.Errorf("unsupported flow file operation %q", request.Operation)
	}
}
