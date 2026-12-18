package ai

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// AgentSpecInput gives application callbacks trusted context and the inherited value.
type AgentSpecInput[T any] struct {
	Context map[string]any
	Base    T
}

// AgentSpec declares a code agent or extends the current files of an existing agent.
// Nil fields inherit the file's value. Empty context and tool slices explicitly replace it.
type AgentSpec struct {
	Name            string
	From            string
	Title           *string
	Description     *string
	Model           *string
	MaxTurns        *int
	ReasoningEffort *string
	Context         []AgentContextField
	Instructions    *string
	Tools           []Tool
	// BuildInstructions replaces fixed instructions with one application callback per binding.
	BuildInstructions func(context.Context, AgentSpecInput[string]) (string, error)
	// SelectTools chooses from the inherited registered tools and any other app-owned tools.
	SelectTools func(AgentSpecInput[[]Tool]) []Tool
}

// DescribeAgents lists files and code declarations without calling builders or opening a provider.
// A derivative replaces the raw file entry in the catalogue while retaining its path and revision.
func (store FileAgentStore) DescribeAgents(specs ...AgentSpec) ([]AgentDescription, error) {
	files, err := store.List()
	if err != nil {
		return nil, err
	}
	sources := make(map[string]AgentDescription, len(files))
	visible := make(map[string]AgentDescription, len(files)+len(specs))
	for _, file := range files {
		entry := file.Description()
		sources[entry.Name] = entry
		visible[entry.Name] = entry
	}
	for _, spec := range specs {
		if err := spec.validate(); err != nil {
			return nil, err
		}
		visible[spec.Name] = spec.describe(sources[spec.From])
		if spec.From != spec.Name && visible[spec.From].Kind == "files" {
			delete(visible, spec.From)
		}
	}
	names := make([]string, 0, len(visible))
	for name := range visible {
		names = append(names, name)
	}
	slices.Sort(names)
	descriptions := make([]AgentDescription, 0, len(names))
	for _, name := range names {
		descriptions = append(descriptions, visible[name])
	}
	return descriptions, nil
}

// BindAgent resolves an app declaration by name and otherwise binds the current agent files.
func (store FileAgentStore) BindAgent(ctx context.Context, name string, specs []AgentSpec, provider Provider, model string, values map[string]any, registered map[string]Tool) (Agent, error) {
	for _, spec := range specs {
		if spec.Name == name {
			return spec.Bind(ctx, store, provider, model, values, registered)
		}
	}
	stored, err := store.Read(name)
	if err != nil {
		return Agent{}, err
	}
	if stored == nil {
		return Agent{}, errors.New("agent files were not found")
	}
	return stored.Bind(provider, model, values, registered)
}

// Bind reads the current base revision and configures the ordinary agent runner.
// Applications use spec.Name in the trusted ConversationScope for durable execution.
func (spec AgentSpec) Bind(ctx context.Context, store FileAgentStore, provider Provider, defaultModel string, values map[string]any, registered map[string]Tool) (Agent, error) {
	if err := spec.validate(); err != nil {
		return Agent{}, err
	}
	var base StoredAgentDefinition
	if spec.From != "" {
		file, err := store.Read(spec.From)
		if err != nil {
			return Agent{}, err
		}
		if file == nil {
			return Agent{}, fmt.Errorf("agent %q extends missing file agent %q", spec.Name, spec.From)
		}
		base = *file
	}
	instructions := RenderAgentInstructions(base.Instructions, values)
	if spec.Instructions != nil {
		instructions = RenderAgentInstructions(*spec.Instructions, values)
	}
	if spec.BuildInstructions != nil {
		text, err := spec.BuildInstructions(ctx, AgentSpecInput[string]{Context: values, Base: instructions})
		if err != nil {
			return Agent{}, err
		}
		instructions = RenderAgentInstructions(text, values)
	}
	tools := spec.Tools
	if tools == nil {
		inherited, err := resolveFileAgentTools(base.Definition, registered, spec.SelectTools != nil)
		if err != nil {
			return Agent{}, err
		}
		tools = inherited
		if spec.SelectTools != nil {
			tools = spec.SelectTools(AgentSpecInput[[]Tool]{Context: values, Base: inherited})
		}
	}
	definition := base.Definition
	definition.Model = preferSpecValue(spec.Model, definition.Model)
	definition.MaxTurns = preferSpecValue(spec.MaxTurns, definition.MaxTurns)
	definition.ReasoningEffort = preferSpecValue(spec.ReasoningEffort, definition.ReasoningEffort)
	return configuredAgent(provider, defaultModel, definition, instructions, tools), nil
}

// validate checks the declaration's identity and which form each override uses.
func (spec AgentSpec) validate() error {
	if !agentFileName.MatchString(spec.Name) || spec.From != "" && !agentFileName.MatchString(spec.From) {
		return errors.New("agent names use lowercase letters, digits and dashes")
	}
	if spec.From == "" && spec.Instructions == nil && spec.BuildInstructions == nil {
		return fmt.Errorf("agent %q needs instructions or a file agent to start from", spec.Name)
	}
	if (spec.Instructions != nil && spec.BuildInstructions != nil) || (spec.Tools != nil && spec.SelectTools != nil) {
		return errors.New("select either fixed or computed instructions and tools")
	}
	if spec.MaxTurns != nil && (*spec.MaxTurns < 1 || *spec.MaxTurns > maxDefinedAgentTurns) {
		return errors.New("maxTurns must be an integer from 1 to 100")
	}
	if spec.ReasoningEffort != nil && !validReasoningEffort(*spec.ReasoningEffort) {
		return errors.New("agent reasoning effort is invalid")
	}
	return nil
}

// describe projects the fields owned by files and those made read-only by code.
func (spec AgentSpec) describe(base AgentDescription) AgentDescription {
	base.Name = spec.Name
	base.Kind = "code"
	if spec.From != "" {
		base.Kind = "files+code"
	}
	base.Title = preferSpecValue(spec.Title, base.Title)
	base.Description = preferSpecValue(spec.Description, base.Description)
	base.Model = preferSpecValue(spec.Model, base.Model)
	base.MaxTurns = preferSpecValue(spec.MaxTurns, base.MaxTurns)
	base.ReasoningEffort = preferSpecValue(spec.ReasoningEffort, base.ReasoningEffort)
	if spec.Context != nil {
		base.Context = slices.Clone(spec.Context)
	}
	if base.Context == nil {
		base.Context = []AgentContextField{}
	}
	if spec.Tools != nil {
		base.Tools = make([]string, 0, len(spec.Tools))
		for _, tool := range spec.Tools {
			base.Tools = append(base.Tools, tool.Name)
		}
	}
	if base.Tools == nil {
		base.Tools = []string{}
	}
	if spec.Instructions != nil {
		base.Instructions = spec.Instructions
	}
	if spec.BuildInstructions != nil {
		base.Instructions = nil
	}
	base.Overrides = []string{}
	for _, field := range []struct {
		name string
		set  bool
	}{
		{"title", spec.Title != nil}, {"description", spec.Description != nil}, {"model", spec.Model != nil},
		{"maxTurns", spec.MaxTurns != nil}, {"reasoningEffort", spec.ReasoningEffort != nil}, {"context", spec.Context != nil},
		{"instructions", spec.Instructions != nil || spec.BuildInstructions != nil}, {"tools", spec.Tools != nil || spec.SelectTools != nil},
	} {
		if field.set {
			base.Overrides = append(base.Overrides, field.name)
		}
	}
	return base
}

// preferSpecValue preserves the distinction between omission and a set code field.
func preferSpecValue[T any](value, inherited *T) *T {
	if value != nil {
		return value
	}
	return inherited
}
