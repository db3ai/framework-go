package flows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"

	"github.com/db3ai/framework-go/ai"
)

// AgentRunBlockType is the shared file-format identifier for a registered agent step.
const AgentRunBlockType = "agent.run"

var agentExitWord = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

// WorkflowAgentBinding resolves a named app-owned agent for this attempt.
// Values contain prompt placeholders. The binder supplies the trusted tools and provider.
type WorkflowAgentBinding func(ctx context.Context, name string, values Values) (ai.Agent, error)

// AgentRunBlock declares the portable agent step, with a fresh conversation per attempt.
func AgentRunBlock(conversations *ai.ConversationStore, bind WorkflowAgentBinding) Block {
	return Block{
		Type:        AgentRunBlockType,
		Name:        "Run agent",
		Description: "Asks an agent from db3/agents; with returns, it answers in fields and can choose the exit.",
		Inputs: Fields{"message": {
			Type: "string", Required: true, Description: "What to ask, usually with references.",
			Editor: json.RawMessage(`{"rows":3}`),
		}},
		Config: Fields{
			"agent":   {Type: "string", Required: true, Description: "Agent name, its folder in db3/agents."},
			"returns": {Type: "object", Description: "Fields the agent answers with: a scalar type or a list of allowed words."},
			"exitOn":  {Type: "string", Description: "The returns field whose allowed words define the exits."},
			"context": {Type: "object", Description: "Values for the agent's {{context.x}} placeholders."},
		},
		Outputs:    Fields{},
		OutputsFor: agentOutputs,
		ExitsFor:   agentExits,
		Run: func(ctx context.Context, input, config Values) (BlockResult, error) {
			return runWorkflowAgent(ctx, conversations, bind, input, config)
		},
	}
}

// agentReturnField is a required scalar or an enumerated string in the answer schema.
type agentReturnField struct {
	Type string   `json:"type"`
	Enum []string `json:"enum,omitempty"`
}

// agentReturns parses literal fields independently of provider execution.
func agentReturns(config Values) (map[string]agentReturnField, error) {
	if config["returns"] == nil {
		return nil, nil
	}
	raw, ok := asObject(config["returns"])
	if !ok || len(raw) == 0 {
		return nil, errors.New("returns lists the fields the agent answers with")
	}
	fields := make(map[string]agentReturnField, len(raw))
	for _, name := range slices.Sorted(maps.Keys(raw)) {
		switch value := raw[name].(type) {
		case string:
			if value == "string" || value == "number" || value == "boolean" {
				fields[name] = agentReturnField{Type: value}
				continue
			}
		case []any:
			words := make([]string, 0, len(value))
			for _, item := range value {
				word, ok := item.(string)
				if !ok || !agentExitWord.MatchString(word) {
					break
				}
				words = append(words, word)
			}
			if len(words) != 0 && len(words) == len(value) {
				fields[name] = agentReturnField{Type: "string", Enum: words}
				continue
			}
		}
		return nil, fmt.Errorf("returns.%s is a string, number, boolean or list of lower-case words", name)
	}
	return fields, nil
}

// agentOutputs exposes reply references to the compiler before a model is called.
func agentOutputs(config Values) (Fields, error) {
	fields, err := agentReturns(config)
	if err != nil {
		return nil, err
	}
	if fields == nil {
		return Fields{"text": {Type: "string", Required: true}}, nil
	}
	output := make(Fields, len(fields))
	for name, field := range fields {
		output[name] = Field{Type: field.Type, Required: true}
	}
	return output, nil
}

// agentExits uses the selected enumeration as the step's authored edge contract.
func agentExits(config Values) ([]string, error) {
	value, exists := config["exitOn"]
	if !exists {
		return nil, nil
	}
	fields, err := agentReturns(config)
	if err != nil {
		return nil, err
	}
	name, _ := value.(string)
	if field := fields[name]; len(field.Enum) != 0 {
		return field.Enum, nil
	}
	return nil, errors.New("exitOn names a returns field given as a list of words")
}

// agentAnswerSchema passes the authored shape to the provider and validates its answer locally.
func agentAnswerSchema(fields map[string]agentReturnField) (*ai.TextSchema, error) {
	schema, err := json.Marshal(Values{
		"type": "object", "properties": fields, "required": slices.Sorted(maps.Keys(fields)),
		"additionalProperties": false,
	})
	if err != nil {
		return nil, err
	}
	return &ai.TextSchema{Name: "flow_step_answer", Schema: schema, Validate: func(reply json.RawMessage) error {
		var values Values
		if json.Unmarshal(reply, &values) != nil || len(values) != len(fields) {
			return ai.ErrStructuredText
		}
		for name, field := range fields {
			value := values[name]
			if !matchesField(value, Field{Type: field.Type}) {
				return ai.ErrStructuredText
			}
			if len(field.Enum) != 0 && !slices.Contains(field.Enum, value.(string)) {
				return ai.ErrStructuredText
			}
		}
		return nil
	}}, nil
}

// agentPlaceholders excludes identities owned by the host, even when a trigger supplies them.
func agentPlaceholders(config Values, step StepContext) Values {
	authored, _ := asObject(config["context"])
	values := make(Values, len(authored)+2)
	for name, value := range authored {
		switch name {
		case "user", "scope", "conversationId", "parentAiRequestId", "flowRunId":
		default:
			values[name] = value
		}
	}
	if step.RunID != "" {
		values["scope"], values["flowRunId"] = step.RunID, step.RunID
	}
	return values
}

// runWorkflowAgent binds the currently saved agent and runs its regular tracked tool loop.
func runWorkflowAgent(ctx context.Context, conversations *ai.ConversationStore, bind WorkflowAgentBinding, input, config Values) (BlockResult, error) {
	var result BlockResult
	if conversations == nil || bind == nil {
		return result, &StepError{Message: "The selected workflow agent is unavailable."}
	}
	step := CurrentStep(ctx)
	name := config["agent"].(string)
	agent, err := bind(ctx, name, agentPlaceholders(config, step))
	if err != nil {
		return result, &StepError{Message: "The selected workflow agent is unavailable."}
	}
	fields, err := agentReturns(config)
	if err != nil {
		return result, &StepError{Message: "The workflow agent returns configuration is invalid."}
	}
	if fields != nil {
		agent.OutputSchema, err = agentAnswerSchema(fields)
		if err != nil {
			return result, err
		}
	}
	scope := ai.ConversationScope{Agent: name, Scope: step.RunID}
	reply, err := conversations.Run(ctx, agent, scope, "", input["message"].(string))
	if err != nil && !errors.Is(err, ai.ErrStructuredText) {
		return result, &StepError{Message: "The workflow agent could not complete its reply."}
	}
	if logErr := logAgentAnswer(ctx, step, conversations, scope, reply); logErr != nil {
		return result, logErr
	}
	if err != nil {
		return result, &StepError{Message: "The agent reply did not match its declared fields."}
	}
	if fields == nil {
		result.Output = Values{"text": reply.Text}
		return result, nil
	}
	if json.Unmarshal([]byte(reply.Text), &result.Output) != nil {
		return result, &StepError{Message: "The agent reply did not match its declared fields."}
	}
	if field, ok := config["exitOn"].(string); ok {
		result.Exit, _ = result.Output[field].(string)
	}
	return result, nil
}

// logAgentAnswer links the workflow step to actual conversation usage without persisting the reply in the event.
func logAgentAnswer(ctx context.Context, step StepContext, conversations *ai.ConversationStore, scope ai.ConversationScope, result ai.ConversationResult) error {
	if step.RunID == "" || result.ConversationID == "" {
		return nil
	}
	usage, _ := conversations.Usage(ctx, scope, result.ConversationID, result.RequestID)
	return step.Log(ctx, LogInfo, scope.Agent+" answered.", Values{"conversationId": result.ConversationID, "costUSD": usage.CompleteCostUSD})
}
