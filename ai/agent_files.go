package ai

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

const (
	agentDefinitionFile = "agent.json"
	agentPromptFile     = "instructions.md"
)

var (
	agentLineEndings        = strings.NewReplacer("\r\n", "\n", "\r", "\n")
	agentTrailingWhitespace = regexp.MustCompile(agentWhitespace + `+$`)
	// Preserve escaped backslashes while restoring the two separators Go's encoder always escapes.
	agentJSONSeparators = strings.NewReplacer(`\\`, `\\`, `\u2028`, "\u2028", `\u2029`, "\u2029")
)

// FileAgentStore reads and edits agent folders through one application-selected root.
type FileAgentStore struct {
	directory string
}

// NewFileAgentStore selects the app's db3/agents directory.
func NewFileAgentStore(directory string) FileAgentStore {
	return FileAgentStore{directory: directory}
}

// StoredAgentDefinition includes the source revision used by the shared catalogue.
type StoredAgentDefinition struct {
	Definition   AgentDefinition
	Instructions string
	Revision     string
	Path         string
}

// FormattedAgentFiles contains version 1 bytes ready to save as one repository change.
type FormattedAgentFiles struct {
	JSON         string
	Instructions string
	Revision     string
}

// FormatAgentFiles validates and formats a definition and prompt for an editor or Git host.
func FormatAgentFiles(data []byte, instructions string) (FormattedAgentFiles, error) {
	definition, err := ParseAgentDefinition(data)
	if err != nil {
		return FormattedAgentFiles{}, err
	}
	return formatAgentFiles(definition, instructions)
}

// formatAgentFiles serializes a validated definition without changing the caller's fields.
func formatAgentFiles(definition AgentDefinition, instructions string) (FormattedAgentFiles, error) {
	if !utf8.ValidString(instructions) {
		return FormattedAgentFiles{}, errors.New("agent instructions must be UTF-8")
	}
	definition.Title = nonEmptyAgentText(definition.Title)
	definition.Description = nonEmptyAgentText(definition.Description)
	definition.Model = nonEmptyAgentText(definition.Model)
	definition.Context = slices.Clone(definition.Context)
	for index := range definition.Context {
		field := &definition.Context[index]
		field.Description = nonEmptyAgentText(field.Description)
		if field.Browser != nil && !*field.Browser {
			field.Browser = nil
		}
	}
	var output bytes.Buffer
	encoder := json.NewEncoder(&output)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "\t")
	if err := encoder.Encode(definition); err != nil {
		return FormattedAgentFiles{}, fmt.Errorf("format agent definition: %w", err)
	}
	encoded := agentJSONSeparators.Replace(output.String())
	instructions = agentTrailingWhitespace.ReplaceAllString(agentLineEndings.Replace(instructions), "")
	if instructions != "" {
		instructions += "\n"
	}
	return FormattedAgentFiles{
		JSON: encoded, Instructions: instructions, Revision: agentFileRevision([]byte(encoded), []byte(instructions)),
	}, nil
}

// nonEmptyAgentText omits empty optional strings from the canonical file.
func nonEmptyAgentText(value *string) *string {
	if value != nil && *value != "" {
		return value
	}
	return nil
}

// AgentFromFiles validates the folder name and revision for a pair of file contents.
func AgentFromFiles(name string, definition, instructions []byte) (StoredAgentDefinition, error) {
	parsed, err := ParseAgentDefinition(definition)
	if err != nil {
		return StoredAgentDefinition{}, err
	}
	if parsed.Name != name {
		return StoredAgentDefinition{}, errors.New("the agent folder and definition name must match")
	}
	if !utf8.Valid(instructions) {
		return StoredAgentDefinition{}, errors.New("agent instructions must be UTF-8")
	}
	return StoredAgentDefinition{Definition: parsed, Instructions: string(instructions), Path: name, Revision: agentFileRevision(definition, instructions)}, nil
}

// agentFileRevision hashes the exact definition and prompt separated by a NUL byte.
func agentFileRevision(definition, instructions []byte) string {
	hash := sha256.New()
	_, _ = hash.Write(definition)
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(instructions)
	return fmt.Sprintf("%x", hash.Sum(nil))
}

// Read looks up a named agent. A missing folder or definition returns a nil agent.
func (store FileAgentStore) Read(name string) (*StoredAgentDefinition, error) {
	if !agentFileName.MatchString(name) {
		return nil, nil
	}
	root, err := os.OpenRoot(store.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return readStoredAgent(root, name)
}

// List returns definitions in folder-name order, skipping folders without definitions.
func (store FileAgentStore) List() ([]StoredAgentDefinition, error) {
	agents := []StoredAgentDefinition{}
	root, err := os.OpenRoot(store.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return agents, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	names, err := listedAgentNames(root)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		agent, err := readStoredAgent(root, name)
		if err != nil {
			return nil, err
		}
		if agent != nil {
			agents = append(agents, *agent)
		}
	}
	return agents, nil
}

// readStoredAgent projects the last complete revision, even during a two-file save.
func readStoredAgent(root *os.Root, name string) (*StoredAgentDefinition, error) {
	for range 2 {
		state, err := readAgentEditState(root, name)
		if err != nil {
			return nil, err
		}
		if state.Before != nil {
			return state.Before.stored(name)
		}
		snapshot, readErr := readAgentFileSnapshot(root, name)
		after, err := readAgentEditState(root, name)
		if err != nil {
			return nil, err
		}
		if after.Before != nil {
			return after.Before.stored(name)
		}
		if state.ID == after.ID {
			if readErr != nil {
				return nil, readErr
			}
			return snapshot.stored(name)
		}
	}
	return nil, ErrAgentDefinitionConflict
}

// readAgentFile permits regular files inside the already confined root.
func readAgentFile(root *os.Root, path string) ([]byte, error) {
	info, err := root.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("agent definitions and instructions must be regular files")
	}
	return root.ReadFile(path)
}

// Description returns the version 1 metadata for a catalogue entry backed by files.
func (stored StoredAgentDefinition) Description() AgentDescription {
	definition := stored.Definition
	tools := make([]string, 0, len(definition.Tools))
	for _, tool := range definition.Tools {
		tools = append(tools, tool.Name)
	}
	folder := "db3/agents/" + stored.Path
	return AgentDescription{
		Name: definition.Name, Kind: "files", Title: definition.Title, Description: definition.Description,
		Model: definition.Model, MaxTurns: definition.MaxTurns, ReasoningEffort: definition.ReasoningEffort,
		Context: definition.Context, Tools: tools, Instructions: &stored.Instructions,
		Overrides: []string{}, Path: &folder, Revision: &stored.Revision,
	}
}

// Bind prepares an ordinary runtime agent using trusted context and application-registered tools.
func (stored StoredAgentDefinition) Bind(provider Provider, defaultModel string, context map[string]any, registered map[string]Tool) (Agent, error) {
	tools, err := resolveFileAgentTools(stored.Definition, registered, false)
	if err != nil {
		return Agent{}, err
	}
	return configuredAgent(provider, defaultModel, stored.Definition, RenderAgentInstructions(stored.Instructions, context), tools), nil
}

// configuredAgent applies either file settings or their effective code overrides to the runner.
func configuredAgent(provider Provider, defaultModel string, definition AgentDefinition, instructions string, tools []Tool) Agent {
	agent := Agent{Provider: provider, Model: defaultModel, Instructions: instructions, Tools: tools}
	if definition.Model != nil {
		agent.Model = *definition.Model
	}
	if definition.MaxTurns != nil {
		agent.MaxRequests = *definition.MaxTurns
	}
	if definition.ReasoningEffort != nil {
		agent.ReasoningEffort = *definition.ReasoningEffort
	}
	return agent
}

// resolveFileAgentTools resolves names to app tools. A selector can start with only the available base tools.
func resolveFileAgentTools(definition AgentDefinition, registered map[string]Tool, allowMissing bool) ([]Tool, error) {
	tools := make([]Tool, 0, len(definition.Tools))
	for _, reference := range definition.Tools {
		tool, configured := registered[reference.Name]
		if !configured || tool.Name != reference.Name || tool.Call == nil {
			if allowMissing {
				continue
			}
			return nil, fmt.Errorf("agent %q uses unregistered tool %q", definition.Name, reference.Name)
		}
		tools = append(tools, tool)
	}
	return tools, nil
}
