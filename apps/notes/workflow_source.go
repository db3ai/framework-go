package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/db3ai/framework-go/flows"
)

const maxWorkflowBytes = 256 << 10

// WorkflowScheduler opens the same catalogue used by the Notes runtime without
// starting a listener or worker. An empty path keeps retained history available.
func WorkflowScheduler(ctx context.Context, pool *sql.DB, path string) (*flows.Durable, error) {
	app := &HTTP{pool: pool}
	var configured *HTTP
	var err error
	if path == "" {
		configured, err = app.withWorkflows(ctx, nil, nil, os.Getenv, nil)
	} else {
		configured, err = app.WithWorkflowPath(ctx, path, os.Getenv)
	}
	if err != nil {
		return nil, err
	}
	return configured.webhooks, nil
}

// WithWorkflowPath loads a preview file or a durable catalogue from a directory.
// Directory-backed workers resolve current flow definitions when admitting new runs.
func (app *HTTP) WithWorkflowPath(ctx context.Context, path string, setting func(string) string) (*HTTP, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode().IsRegular() {
		definition, err := readWorkflow(path)
		if err != nil {
			return nil, err
		}
		return app.withWorkflows(ctx, []flows.Definition{definition}, &definition, setting, nil)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("select a Notes workflow file or directory")
	}
	files := flows.NewFileDefinitionStore(path).WithMaxBytes(maxWorkflowBytes).TopLevelOnly()
	entries, err := files.List()
	if err != nil {
		return nil, err
	}
	var definitions []flows.Definition
	var preview *flows.Definition
	for _, entry := range entries {
		definition := entry.Graph
		definitions = append(definitions, definition)
		if entry.Path == "note-intake.flow.json" {
			preview = &definition
		}
	}
	if len(definitions) == 0 {
		return nil, fmt.Errorf("the Notes workflow directory needs at least one .flow.json file")
	}
	return app.withWorkflows(ctx, definitions, preview, setting, &files)
}

// findWorkflowFile resolves the current source by its stable ID or unique authored name.
func findWorkflowFile(files flows.FileDefinitionStore, key string) (flows.StoredDefinition, error) {
	records, err := files.List()
	if err != nil {
		return flows.StoredDefinition{}, err
	}
	var selected *flows.StoredDefinition
	for index := range records {
		record := &records[index]
		if record.Graph.ID != key && record.Graph.Name != key {
			continue
		}
		if selected != nil {
			return flows.StoredDefinition{}, errors.New("the Notes workflow name is duplicated")
		}
		selected = record
	}
	if selected == nil {
		return flows.StoredDefinition{}, sql.ErrNoRows
	}
	return *selected, nil
}

// readWorkflow bounds and decodes the contents of an app-owned definition file.
func readWorkflow(path string) (flows.Definition, error) {
	file, err := os.Open(path)
	if err != nil {
		return flows.Definition{}, err
	}
	defer file.Close()
	source, err := io.ReadAll(io.LimitReader(file, maxWorkflowBytes+1))
	if err != nil {
		return flows.Definition{}, err
	}
	definition, err := decodeWorkflow(source)
	if err != nil {
		return flows.Definition{}, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return definition, nil
}

// decodeWorkflow enforces the same source limit for files and in-memory callers.
func decodeWorkflow(source []byte) (flows.Definition, error) {
	var definition flows.Definition
	if len(source) > maxWorkflowBytes {
		return definition, fmt.Errorf("Notes workflow source exceeds 256 KiB")
	}
	if err := json.Unmarshal(source, &definition); err != nil {
		return definition, fmt.Errorf("invalid Notes workflow JSON: %w", err)
	}
	return definition, nil
}
