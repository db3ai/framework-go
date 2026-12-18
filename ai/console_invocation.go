package ai

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
)

// ConsoleInvocation carries the standard arguments for an app-owned agents:run command.
type ConsoleInvocation struct {
	Name, Message, ConversationID string
	Values                        map[string]any
}

// ConsoleArgumentError reports a stable input error before application startup.
type ConsoleArgumentError struct {
	Code, Message string
}

// Error returns the safe message intended for the CLI operator.
func (failure *ConsoleArgumentError) Error() string { return failure.Message }

// ParseConsoleInvocation reads the portable agent name, message, context and optional resume ID.
// The caller is a trusted process operator. HTTP routes must obtain identities through their own authorization.
func ParseConsoleInvocation(args []string) (ConsoleInvocation, *ConsoleArgumentError) {
	var invocation ConsoleInvocation
	options := flag.NewFlagSet("agents:run", flag.ContinueOnError)
	options.SetOutput(io.Discard)
	options.StringVar(&invocation.Message, "message", "", "Message to the selected agent")
	options.StringVar(&invocation.ConversationID, "conversation", "", "Continue a saved conversation")
	raw := options.String("context", "", "Trusted context as JSON")
	invalid := &ConsoleArgumentError{Code: "invalid_input", Message: "Supply the agent name and --message, with optional --context or --conversation."}
	if err := options.Parse(args); err != nil || options.NArg() == 0 || options.Arg(0) == "" {
		return invocation, invalid
	}
	invocation.Name = options.Arg(0)
	if err := options.Parse(options.Args()[1:]); err != nil || options.NArg() != 0 || invocation.Message == "" {
		return invocation, invalid
	}
	var parsed any
	if *raw != "" && json.Unmarshal([]byte(*raw), &parsed) != nil {
		return invocation, &ConsoleArgumentError{Code: "invalid_context", Message: "--context must be JSON."}
	}
	invocation.Values = map[string]any{"user": "console", "scope": "console"}
	if object, ok := parsed.(map[string]any); ok {
		for key, value := range object {
			invocation.Values[key] = value
		}
	}
	if invocation.ConversationID == "" {
		invocation.ConversationID, _ = invocation.Values["conversationId"].(string)
	} else {
		invocation.Values["conversationId"] = invocation.ConversationID
	}
	return invocation, nil
}

// Scope binds saved history to the same agent, actor and scope selected by the operator.
func (invocation ConsoleInvocation) Scope() ConversationScope {
	return ConversationScope{Agent: invocation.Name, User: consoleIdentity(invocation.Values["user"]), Scope: consoleIdentity(invocation.Values["scope"])}
}

// consoleIdentity reads a string identity or the ID in an application record reference.
func consoleIdentity(value any) string {
	if text, ok := value.(string); ok {
		return text
	}
	if reference, ok := value.(map[string]any); ok && reference["id"] != nil {
		return fmt.Sprint(reference["id"])
	}
	return ""
}
