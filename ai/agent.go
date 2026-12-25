// Package ai composes model providers with authorized, bounded application tools.
package ai

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ToolCall represents one provider-issued request to invoke a registered tool.
type ToolCall struct {
	ID       string
	Name     string
	Argument json.RawMessage
	// Computer identifies an on-device Responses action rather than a function result.
	Computer bool `json:"computer,omitempty"`
	// ApplyPatch preserves the native file operation when the call is saved or replayed.
	ApplyPatch bool `json:"applyPatch,omitempty"`
	// Shell preserves the native command action when the call is saved or replayed.
	Shell bool `json:"shell,omitempty"`
}

// Message is one turn or tool result in a model's working conversation.
type Message struct {
	Role       string
	Text       string
	Calls      []ToolCall
	ToolCallID string
	// DisplayID binds saved assistant output to the same audited model-call identity as live text.
	DisplayID string `json:"displayId,omitempty"`
	// Files contains durable media identities. Only the model adapter receives hydrated inputs.
	Files []string `json:"files,omitempty"`
	// Images are available only inside the current provider call.
	Images []ModelImage `json:"-"`
	// Parts carries application-built interleaved text and private rasters on user messages.
	Parts []UserInputPart `json:"-"`
	// Documents are transient upload sources and are never serialized into checkpoints or audits.
	Documents []ModelDocument `json:"-"`
	// Usage describes the last provider call and is excluded from dialogue messages.
	Usage *TokenUsage `json:"-"`
	// HostedSearches are completed or failed provider actions owned by this response.
	HostedSearches []HostedSearchCall `json:"hostedSearches,omitempty"`
	// HostedFileSearches are terminal Responses file search receipts.
	HostedFileSearches []HostedFileSearchCall `json:"hostedFileSearches,omitempty"`
	// HostedImages contains verified image results with optional private storage references.
	HostedImages       []HostedImageCall `json:"hostedImages,omitempty"`
	Citations          []URLCitation     `json:"citations,omitempty"`
	FileCitations      []FileCitation    `json:"fileCitations,omitempty"`
	compaction         json.RawMessage
	responses          []json.RawMessage
	hostedContinuation *hostedContinuation
	computer           *computerOutput
	toolImage          *ModelImage
}

// hasHostedTools detects provider-owned receipts that must stay on their original account.
func (message Message) hasHostedTools() bool {
	return len(message.HostedSearches)+len(message.HostedFileSearches)+len(message.HostedImages) != 0
}

// ToolDefinition is the model-facing contract of a function.
type ToolDefinition struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
	// Strict overrides the provider's function schema mode when set.
	Strict *bool `json:"strict,omitempty"`
}

// Tool implements an application-owned function. Call must check domain
// permissions independently of the arguments supplied by the model.
type Tool struct {
	ToolDefinition
	// Title is the display name shown beside tool activity.
	Title string
	// MaxArgumentBytes and MaxResultBytes opt into larger payloads. Zero uses ordinary tool limits.
	MaxArgumentBytes int
	MaxResultBytes   int
	Call             func(context.Context, json.RawMessage) (any, error)
	// Recover resolves a previously started call using application-owned durable state.
	Recover    func(context.Context, ToolCall) (any, error)
	computer   *computerRun
	applyPatch bool
	shell      bool
	viewImage  bool
}

// Request contains a model name, the current conversation and the available tools.
type Request struct {
	Model           string
	Messages        []Message
	Tools           []ToolDefinition
	ReasoningEffort string
	// OutputSchema constrains the final reply without removing the available tools.
	OutputSchema *TextSchema
	// MaxOutputTokens limits one model call. Zero leaves the provider default in place.
	MaxOutputTokens uint32
	// CompactAfterTokens asks the Responses adapter to compact at this positive token count. Zero leaves provider defaults in place.
	CompactAfterTokens uint32
	// WebSearch enables provider-run search for this request.
	WebSearch *HostedWebSearch
	// FileSearch enables provider-run retrieval over approved vector stores.
	FileSearch *HostedFileSearch
	// ImageGeneration enables the provider to create images during a response.
	ImageGeneration *HostedImageGeneration
	// Computer enables native computer calls on the selected Responses account.
	Computer          *ComputerToolConfig
	hostedImageLoader HostedImageLoader
	compactImages     bool
	checkpoint        json.RawMessage
	keepLeadingSystem bool
	onCompacting      func() error
	toolArgumentBytes int
	applyPatch        bool
	shell             bool
	viewImage         bool
}

// Provider returns an assistant message for one model call.
type Provider interface {
	Complete(context.Context, Request) (Message, error)
}

// Result is the bounded outcome of an agent run.
type Result struct {
	Text               string
	Requests           int
	ToolCalls          int
	HostedSearches     []HostedSearchCall     `json:"hostedSearches,omitempty"`
	HostedFileSearches []HostedFileSearchCall `json:"hostedFileSearches,omitempty"`
	HostedImages       []HostedImageCall      `json:"hostedImages,omitempty"`
	Citations          []URLCitation          `json:"citations,omitempty"`
	FileCitations      []FileCitation         `json:"fileCitations,omitempty"`
	// OutputMetadata holds approved application references associated with the saved result.
	OutputMetadata    json.RawMessage `json:"outputMetadata,omitempty"`
	contextCheckpoint []byte
	displayID         string
}

// assistantMessage preserves the observed identity for replacement of a partial live message.
func (result Result) assistantMessage() Message {
	return Message{Role: "assistant", Text: result.Text, DisplayID: result.displayID,
		HostedSearches: result.HostedSearches, HostedFileSearches: result.HostedFileSearches, HostedImages: result.HostedImages,
		Citations: result.Citations, FileCitations: result.FileCitations}
}

// Agent runs provider calls and authorized tools until it has a final response.
// Each run starts a fresh conversation.
type Agent struct {
	Provider     Provider
	Model        string
	Instructions string
	Tools        []Tool
	// BuildInput prepares ordered model messages at the start of each attempt or preview.
	BuildInput AgentInputBuilder
	// Skills are trusted guides selected for this agent before the provider run.
	Skills          []AgentSkill
	MaxRequests     int
	ReasoningEffort string
	// OutputSchema is sent with model requests and checked against the final assistant reply.
	OutputSchema *TextSchema
	// MaxOutputTokens limits each model call independently of the agent's turn limit.
	MaxOutputTokens uint32
	// CompactAfterTokens enables server-side Responses compaction for this agent.
	CompactAfterTokens uint32
	// ContextWindowTokens is the known context capacity of Model. Zero leaves capacity unknown.
	ContextWindowTokens uint32
	// WebSearch supplies the trusted search capability for this agent's model requests.
	WebSearch *HostedWebSearch
	// FileSearch enables retrieval on the application's configured OpenAI account.
	FileSearch *HostedFileSearch
	// ImageGeneration and StoreHostedImage select the hosted image tool and its application storage.
	ImageGeneration  *HostedImageGeneration
	StoreHostedImage HostedImageStore
	// LoadHostedImage reopens stored output when Responses must replay the accepted image call.
	LoadHostedImage HostedImageLoader
	// Computer attaches the browser the application allocated for this run.
	Computer         *ComputerTool
	ResolveUserImage ResolveUserImage
	ResolveUserFile  ResolveUserFile
	ReadAttachedRows AttachedRowsReader
	// PastConversations enables saved history on durable ConversationStore and QueuedAgents runs.
	PastConversations *AgentPastConversations
	// Credits configures prepaid accounting for direct runs through ConversationStore.
	Credits *AgentCredits
	// Usage describes an optional app-priced root operation before provider work.
	Usage *UsageCharge
	// BeforeQueuedRun rechecks app state after the worker claims the FIFO turn,
	// including on attempts that only need to settle existing provider usage.
	BeforeQueuedRun func(context.Context, QueuedAttempt) error
	// OpenQueuedRun binds an app resource to the claimed attempt and can configure
	// its isolated agent copy. The worker releases any returned scope on exit.
	OpenQueuedRun func(context.Context, QueuedAttempt, *Agent) (QueuedRunScope, error)
	// AfterFinalOutput verifies domain state before a new response becomes a
	// successful assistant message. Returned metadata must be safe for the owner.
	AfterFinalOutput func(context.Context, RunIdentity, Result) (map[string]any, error)
}

const (
	maxToolResultBytes       = 32 << 10
	defaultToolArgumentBytes = 32 << 10
	maxToolArgumentBudget    = 8 << 20
	maxToolResultBudget      = 2 << 20
)

// Run executes a bounded turn. Any unexpected tool name or invalid call fails
// before the callback is invoked. Callbacks receive the application's context.
func (agent Agent) Run(ctx context.Context, prompt string) (Result, error) {
	budget, _ := ctx.Value(agentCreditBudgetKey{}).(*agentCreditBudget)
	if agent.Credits != nil || budget != nil {
		return Result{}, errors.New("agent credits require a durable conversation run")
	}
	if agent.PastConversations.enabled() {
		return Result{}, errors.New("past conversations require a durable agent run")
	}
	result, err := agent.run(ctx, prompt, nil, nil)
	if err != nil {
		return Result{}, err
	}
	if err := agent.approveFinalOutput(ctx, RunIdentity{}, &result); err != nil {
		return Result{}, err
	}
	return result, nil
}

// run uses authorized prior turns and persists complete tool batches when an
// application has admitted a durable writer.
func (agent Agent) run(ctx context.Context, prompt string, history []Message, saveTools func([]Message) error) (Result, error) {
	return agent.runWithCheckpoint(ctx, Message{Role: "user", Text: prompt}, &promptHistory{messages: history}, saveTools, nil, nil, nil)
}

// prepareRequest validates model settings and expands the registered skill tools on a local copy.
func (agent Agent) prepareRequest() (Agent, int, error) {
	if agent.OutputSchema != nil && !agent.OutputSchema.valid() {
		return agent, 0, errors.New("AI agent output requires a named JSON schema and local validator")
	}
	if len(agent.Skills) != 0 {
		skills := MergeSkills(agent.Skills)
		tools, err := SkillTools(skills)
		if err != nil {
			return agent, 0, err
		}
		agent.Instructions = strings.TrimSpace(agent.Instructions + "\n\n" + SkillInstructions(skills))
		agent.Tools = append(slices.Clone(agent.Tools), tools...)
	}
	limit := agent.MaxRequests
	if limit == 0 {
		limit = 8
	}
	if limit < 1 || limit > maxDefinedAgentTurns || len(agent.Tools) > 32 {
		return agent, 0, errors.New("agent request or tool limit is invalid")
	}
	if agent.ReasoningEffort != "" && !validReasoningEffort(agent.ReasoningEffort) {
		return agent, 0, errors.New("agent reasoning effort is invalid")
	}
	if agent.WebSearch != nil {
		if err := agent.WebSearch.validate(); err != nil {
			return agent, 0, err
		}
	}
	if agent.FileSearch != nil {
		if err := agent.FileSearch.Validate(); err != nil {
			return agent, 0, err
		}
	}
	if agent.ImageGeneration != nil {
		if err := agent.ImageGeneration.Validate(); err != nil {
			return agent, 0, err
		}
	}
	if agent.Computer != nil && (agent.Computer.Driver == nil || !agent.Computer.valid()) {
		return agent, 0, errors.New("an authorized browser and bounded viewport are required")
	}
	return agent, limit, nil
}

// requestTools validates the application-owned tools before any provider call can be prepared.
func (agent Agent) requestTools() (map[string]Tool, []ToolDefinition, int, error) {
	byName := make(map[string]Tool, len(agent.Tools)+1)
	definitions := make([]ToolDefinition, 0, len(agent.Tools)+1)
	toolArgumentBytes := 0
	for _, tool := range agent.Tools {
		if tool.Call == nil || tool.Name == "" || !object(tool.Parameters) ||
			tool.MaxArgumentBytes < 0 || tool.MaxArgumentBytes > maxToolArgumentBudget ||
			tool.MaxResultBytes < 0 || tool.MaxResultBytes > maxToolResultBudget {
			return nil, nil, 0, errors.New("invalid agent tool definition")
		}
		if _, duplicate := byName[tool.Name]; duplicate {
			return nil, nil, 0, errors.New("duplicate agent tool definition")
		}
		definitions = append(definitions, tool.ToolDefinition)
		byName[tool.Name] = tool
		toolArgumentBytes = max(toolArgumentBytes, tool.MaxArgumentBytes)
	}
	return byName, definitions, toolArgumentBytes, nil
}

// providerRequest keeps trusted model settings and registered capabilities identical for preview and execution.
func (agent Agent) providerRequest(input []Message, definitions []ToolDefinition, byName map[string]Tool, toolArgumentBytes int) Request {
	request := Request{Model: agent.Model, Messages: input, Tools: definitions, ReasoningEffort: agent.ReasoningEffort,
		OutputSchema: agent.OutputSchema, MaxOutputTokens: agent.MaxOutputTokens,
		CompactAfterTokens: agent.CompactAfterTokens, WebSearch: agent.WebSearch, FileSearch: agent.FileSearch,
		ImageGeneration: agent.ImageGeneration, hostedImageLoader: agent.LoadHostedImage,
		compactImages: agent.StoreHostedImage != nil && agent.LoadHostedImage != nil, toolArgumentBytes: toolArgumentBytes,
		keepLeadingSystem: agent.BuildInput != nil && agent.Instructions == "",
		applyPatch:        byName[patchToolName].applyPatch, shell: byName[shellToolName].shell,
		viewImage: byName[codingImageToolName].viewImage}
	if agent.Computer != nil {
		request.Computer = &agent.Computer.ComputerToolConfig
	}
	return request
}

// runWithCheckpoint resumes completed tools and delegates interrupted effects
// only to the registered recovery callback.
func (agent Agent) runWithCheckpoint(ctx context.Context, prompt Message, history *promptHistory, saveTools func([]Message) error, checkpoint *turnCheckpoint, steer func() ([]Message, error), stream *agentStream) (Result, error) {
	if agent.Provider == nil || strings.TrimSpace(agent.Model) == "" || strings.TrimSpace(prompt.Text) == "" {
		return Result{}, errors.New("agent requires a provider, model and input")
	}
	agent, limit, err := agent.prepareRequest()
	if err != nil {
		return Result{}, err
	}
	agent.Provider = bindProviderRun(agent.Provider)
	if checkpoint != nil {
		saved, err := hostedCheckpoint(checkpoint.items)
		if err != nil {
			return Result{}, err
		}
		if saved != nil {
			if err := pinHostedCheckpoint(agent.Provider, agent.Model, saved); err != nil {
				return Result{}, err
			}
		}
	}
	account, contextModel := compactionTarget(agent.Provider, agent.Model)
	if agent.CompactAfterTokens != 0 && contextModel == "" {
		return Result{}, errors.New("AI compaction requires a Responses provider")
	}
	rows := newAttachedRows(agent.ReadAttachedRows, history.messages)
	if rows != nil {
		rows.include([]Message{prompt})
	} else {
		rows = newAttachedRows(agent.ReadAttachedRows, []Message{prompt})
	}
	previous := history.messages
	var continuation *modelCheckpoint
	if saved := history.context; saved != nil && saved.Account == account && saved.Model == contextModel {
		continuation = saved
		previous = append(saved.appendTail(nil), history.later...)
	}
	build, err := agent.buildModelInput(ctx, previous, prompt, continuation != nil)
	if err != nil {
		return Result{}, err
	}
	if !build.UseCompactedHistory {
		continuation = nil
	}
	if agent.BuildInput != nil {
		if rows != nil {
			rows.include(build.Messages)
		} else {
			rows = newAttachedRows(agent.ReadAttachedRows, build.Messages)
		}
	}
	messages := build.Messages
	instructions := 0
	if agent.Instructions != "" {
		messages = append([]Message{{Role: "system", Text: agent.Instructions}}, messages...)
		instructions = 1
	} else if agent.BuildInput != nil {
		// Compaction clears discarded elements from the agent's working slice.
		messages = slices.Clone(messages)
	}
	byName, definitions, toolArgumentBytes, err := agent.requestTools()
	if err != nil {
		return Result{}, err
	}
	if agent.Computer != nil {
		if _, duplicate := byName[computerToolName]; duplicate || len(byName) == 32 {
			return Result{}, errors.New("native computer use requires one reserved tool slot")
		}
		byName[computerToolName] = Tool{Title: "Use browser visually",
			ToolDefinition:   ToolDefinition{Name: computerToolName, Description: "Inspect and operate the authorized browser."},
			MaxArgumentBytes: maxComputerArgumentBytes,
			computer:         &computerRun{tool: agent.Computer, actionsLeft: 60, bytesLeft: maxComputerHistoryBytes}}
	}
	if rows != nil {
		if _, duplicate := byName[readAttachedRowsName]; duplicate || len(byName) == 32 {
			return Result{}, errors.New("attached spreadsheet rows need one reserved tool slot")
		}
		tool := rows.tool()
		byName[tool.Name] = tool
		definitions = append(definitions, tool.ToolDefinition)
		if checkpoint != nil {
			rows.include(checkpoint.items)
		}
	}
	result := Result{}
	ctx = withAgentAllowance(ctx, agent.Usage, definitions, checkpoint != nil)
	ctx, closeCommands := newCommandScope(ctx)
	defer closeCommands()
	seen := map[string]bool{}
	if checkpoint != nil {
		var err error
		messages, err = restoreTools(ctx, byName, checkpoint, messages, &result, seen, limit)
		if err != nil {
			return Result{}, err
		}
	}
	computerUsed := false
	for result.Requests < limit {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		if steer != nil {
			additional, err := steer()
			if err != nil {
				return Result{}, err
			}
			messages = append(messages, additional...)
			if rows != nil {
				rows.include(additional)
			}
		}
		input, err := agent.modelInput(ctx, messages)
		if err != nil {
			return Result{}, err
		}
		request := agent.providerRequest(input, definitions, byName, toolArgumentBytes)
		if continuation != nil {
			request.checkpoint = continuation.Item
		}
		message, err := agent.Provider.Complete(ctx, request)
		if err != nil {
			return Result{}, err
		}
		result.Requests++
		for index := range message.HostedImages {
			image := &message.HostedImages[index]
			if err := retainHostedImage(ctx, agent.StoreHostedImage, image); err != nil {
				return Result{}, errors.Join(ErrHostedImageRetention, err)
			}
			if agent.StoreHostedImage != nil {
				image.Bytes = nil
			}
		}
		if stream != nil {
			for _, call := range message.HostedSearches {
				if err := stream.hostedSearch(call); err != nil {
					return Result{}, err
				}
			}
			for _, call := range message.HostedFileSearches {
				if err := stream.hostedFileSearch(call); err != nil {
					return Result{}, err
				}
			}
			for _, call := range message.HostedImages {
				if err := stream.hostedImage(call); err != nil {
					return Result{}, err
				}
			}
		}
		if len(message.compaction) != 0 {
			continuation = &modelCheckpoint{Account: account, Model: contextModel, Item: message.compaction}
			clear(messages[instructions:])
			messages = messages[:instructions]
		}
		if len(message.Calls) == 0 {
			if agent.OutputSchema != nil {
				if err := agent.OutputSchema.validateOutput(json.RawMessage(message.Text)); err != nil {
					return Result{}, err
				}
			}
			result.Text = message.Text
			result.HostedSearches = message.HostedSearches
			result.HostedFileSearches = message.HostedFileSearches
			result.HostedImages = message.HostedImages
			result.Citations = message.Citations
			result.FileCitations = message.FileCitations
			result.displayID = message.DisplayID
			if !computerUsed {
				result.contextCheckpoint, err = compactedState(continuation, messages[instructions:], message)
			}
			return result, err
		}
		ids := seen
		if checkpoint == nil && agent.Computer == nil && !request.applyPatch && !request.shell && !request.viewImage {
			ids = map[string]bool{}
		}
		if err := checkToolBatch(message.Calls, byName, ids, result, limit); err != nil {
			return Result{}, err
		}
		message.Role = "assistant"
		batchStart := len(messages)
		messages = append(messages, message)
		if checkpoint != nil {
			if err := checkpoint.save(message.withoutComputerInput()); err != nil {
				return Result{}, err
			}
		}
		for _, call := range message.Calls {
			tool := byName[call.Name]
			eventCall := call.withoutComputerInput()
			if stream != nil {
				if err := stream.toolCalling(tool, eventCall); err != nil {
					return Result{}, err
				}
			}
			output, err := runTool(ctx, tool, call, false)
			if err != nil {
				if stream != nil {
					err = errors.Join(err, stream.toolFinished(eventCall, output, err))
				}
				return Result{}, err
			}
			computerUsed = computerUsed || call.Computer
			if checkpoint != nil {
				if err := checkpoint.save(output.withoutToolImage()); err != nil {
					return Result{}, err
				}
			}
			result.ToolCalls++
			messages = append(messages, output)
		}
		if saveTools != nil {
			saved := slices.Clone(messages[batchStart:])
			saved[0] = saved[0].withoutComputerInput()
			for index := 1; index < len(saved); index++ {
				saved[index] = saved[index].withoutToolImage()
			}
			if err := saveTools(saved); err != nil {
				return Result{}, err
			}
		}
		if stream != nil {
			for index, call := range message.Calls {
				if err := stream.toolFinished(call.withoutComputerInput(), messages[batchStart+index+1], nil); err != nil {
					return Result{}, err
				}
			}
		}
	}
	return Result{}, errors.New("agent reached its request limit")
}

// checkToolBatch validates the whole provider batch before any effect happens.
func checkToolBatch(calls []ToolCall, tools map[string]Tool, seen map[string]bool, result Result, limit int) error {
	if len(calls) > 8 || result.ToolCalls+len(calls) > 32 || result.Requests >= limit {
		return errors.New("agent tool work exceeds the configured budget")
	}
	var computerValidation *computerRun
	for _, call := range calls {
		tool, found := tools[call.Name]
		argumentLimit := tool.MaxArgumentBytes
		if argumentLimit == 0 {
			argumentLimit = defaultToolArgumentBytes
		}
		if !found || seen[call.ID] || call.ID == "" ||
			len(call.Argument) > argumentLimit || !object(call.Argument) || call.Computer != (tool.computer != nil) ||
			call.ApplyPatch != tool.applyPatch || call.Shell != tool.shell {
			return errors.New("provider returned an invalid or unauthorized tool call")
		}
		if call.Computer {
			if computerValidation == nil {
				copy := *tool.computer
				computerValidation = &copy
			}
			actions, _, err := computerValidation.decode(call)
			if err != nil {
				return err
			}
			computerValidation.actionsLeft -= len(actions)
			computerValidation.observed = true
		}
		seen[call.ID] = true
	}
	return nil
}

// runTool calls an explicitly registered handler. Recovery never falls back
// to the normal effect when the checkpoint has no result.
func runTool(ctx context.Context, tool Tool, call ToolCall, recovering bool) (Message, error) {
	if err := ctx.Err(); err != nil {
		return Message{}, err
	}
	execution := CurrentToolExecution(ctx)
	execution.CallID = call.ID
	ctx = context.WithValue(ctx, toolExecutionKey{}, execution)
	if tool.computer != nil {
		return tool.computer.execute(ctx, call)
	}
	var value any
	var err error
	if recovering {
		if tool.Recover == nil {
			return Message{}, ErrInterruptedTool
		}
		value, err = tool.Recover(ctx, call)
	} else {
		value, err = tool.Call(ctx, call.Argument)
	}
	if err != nil {
		if recovering && errors.Is(err, ErrInterruptedTool) {
			return Message{}, ErrInterruptedTool
		}
		if errors.Is(err, ErrAllowanceExceeded) {
			return Message{}, ErrAllowanceExceeded
		}
		for _, refusal := range []agentCreditRefusal{ErrRunCreditsExhausted, ErrRunCreditLimit} {
			if errors.Is(err, refusal) {
				return Message{}, refusal
			}
		}
		return Message{}, fmt.Errorf("agent tool %s failed", call.Name)
	}
	resultLimit := tool.MaxResultBytes
	if resultLimit == 0 {
		resultLimit = maxToolResultBytes
	}
	if text, ok := value.(toolText); ok {
		if len(text) > resultLimit {
			return Message{}, errors.New("tool output is invalid or exceeds the output limit")
		}
		return Message{Role: "tool", Text: string(text), ToolCallID: call.ID}, nil
	}
	output := Message{Role: "tool", ToolCallID: call.ID}
	if picture, ok := value.(toolImageOutput); ok {
		output.toolImage = &picture.image
		value = picture.receipt
	}
	encoded, err := json.Marshal(value)
	if err != nil || len(encoded) > resultLimit {
		return Message{}, errors.New("tool output is invalid or exceeds the output limit")
	}
	output.Text = string(encoded)
	return output, nil
}

// withoutToolImage projects a tool result into its durable metadata-only representation.
func (message Message) withoutToolImage() Message {
	message.toolImage = nil
	return message
}

// object checks the outer JSON shape. Each application tool validates its own fields.
func object(data json.RawMessage) bool {
	var fields map[string]json.RawMessage
	return json.Unmarshal(data, &fields) == nil && fields != nil
}
