package ai

// AgentCatalog describes the agents and independently selectable tools in a
// release. It contains metadata only and can be encoded before opening an app.
type AgentCatalog struct {
	FormatVersion int                `json:"formatVersion"`
	Agents        []AgentDescription `json:"agents"`
	Tools         []CatalogTool      `json:"tools"`
}

// AgentDescription is the version 1 JSON metadata for one agent.
type AgentDescription struct {
	Name            string              `json:"name"`
	Kind            string              `json:"kind"`
	Title           *string             `json:"title"`
	Description     *string             `json:"description"`
	Model           *string             `json:"model"`
	MaxTurns        *int                `json:"maxTurns"`
	ReasoningEffort *string             `json:"reasoningEffort"`
	Context         []AgentContextField `json:"context"`
	Tools           []string            `json:"tools"`
	Instructions    *string             `json:"instructions"`
	Overrides       []string            `json:"overrides"`
	Path            *string             `json:"path"`
	Revision        *string             `json:"revision"`
	ClassName       *string             `json:"className"`
}

// AgentContextField describes a value the host supplies, without its contents.
type AgentContextField struct {
	Name        string  `json:"name"`
	Description *string `json:"description,omitempty"`
	Browser     *bool   `json:"browser,omitempty"`
}

// CatalogTool describes a reusable tool offered independently of one agent.
type CatalogTool struct {
	ToolDefinition
	Title string `json:"title"`
}

// NewAgentCatalog constructs a versioned catalogue with arrays for empty lists.
func NewAgentCatalog(agents []AgentDescription, tools []CatalogTool) AgentCatalog {
	return AgentCatalog{
		FormatVersion: 1,
		Agents:        append([]AgentDescription{}, agents...),
		Tools:         append([]CatalogTool{}, tools...),
	}
}

// DescribeCodeAgent projects a code-defined agent's tool declarations and run
// limit. Its model and instructions can be set explicitly when safe to display.
func DescribeCodeAgent(name string, maxTurns int, tools ...ToolDefinition) AgentDescription {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return AgentDescription{
		Name: name, Kind: "code", MaxTurns: &maxTurns,
		Context: []AgentContextField{}, Tools: names, Overrides: []string{},
	}
}
