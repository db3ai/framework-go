package ai

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ProviderEndpoint describes the compatible API exposed by a registered provider.
type ProviderEndpoint struct {
	BaseURL   string
	Responses bool
}

// DefaultProviderEndpoint resolves the same stable provider identities as the TypeScript edition.
func DefaultProviderEndpoint(name string) (ProviderEndpoint, bool) {
	switch name {
	case "openai":
		return ProviderEndpoint{BaseURL: "https://api.openai.com/v1", Responses: true}, true
	case "openrouter":
		return ProviderEndpoint{BaseURL: "https://openrouter.ai/api/v1", Responses: true}, true
	case "groq":
		return ProviderEndpoint{BaseURL: "https://api.groq.com/openai/v1"}, true
	case "xai":
		return ProviderEndpoint{BaseURL: "https://api.x.ai/v1"}, true
	case "deepseek":
		return ProviderEndpoint{BaseURL: "https://api.deepseek.com/v1"}, true
	default:
		return ProviderEndpoint{}, false
	}
}

// ProviderRoute pairs a provider's configured model and connection with its durable audit identity.
type ProviderRoute struct {
	Name       string
	Model      string
	Connection *ChatProvider
}

// ProviderChoice selects a registered account and optionally pins the model for that attempt.
type ProviderChoice struct {
	Provider string `json:"provider"`
	Model    string `json:"model,omitempty"`
}

// ProviderSelection preserves attempt order. Nil inherits the caller's default
// and an explicitly empty selection uses OpenAI.
type ProviderSelection []ProviderChoice

// Validate checks selection names and pinned models without accessing any account.
func (selection ProviderSelection) Validate() error {
	for _, choice := range selection {
		if _, known := DefaultProviderEndpoint(choice.Provider); !known {
			return errors.New("AI selection contains an unknown provider")
		}
		if choice.Model != "" && !validProviderModel(choice.Model) {
			return errors.New("AI selection contains an invalid pinned model")
		}
	}
	return nil
}

// ProviderChain tries configured model providers in order. Its state can be shared among requests.
// Embeddings and images use the explicitly supplied OpenAI connection.
type ProviderChain struct {
	configured map[string]ProviderRoute
	defaults   ProviderSelection
	auxiliary  *ChatProvider
}

// NewProviderChain binds an ordered, immutable set of initialized providers.
func NewProviderChain(routes []ProviderRoute, openAI *ChatProvider) (*ProviderChain, error) {
	for _, route := range routes {
		if !validProviderModel(route.Model) {
			return nil, fmt.Errorf("AI provider %s requires a configured model", route.Name)
		}
	}
	return NewProviderChainWithDefaults(routes, nil, openAI)
}

// NewProviderChainWithDefaults separates configured connections from the app's default order.
// A connection without a default model can run when an explicit selection pins that model.
func NewProviderChainWithDefaults(routes []ProviderRoute, defaults ProviderSelection, openAI *ChatProvider) (*ProviderChain, error) {
	if len(routes) == 0 {
		return nil, errors.New("AI requires at least one configured provider")
	}
	if err := defaults.Validate(); err != nil {
		return nil, err
	}
	if defaults == nil {
		defaults = make(ProviderSelection, 0, len(routes))
		for _, route := range routes {
			defaults = append(defaults, ProviderChoice{Provider: route.Name})
		}
	}
	result := &ProviderChain{
		configured: make(map[string]ProviderRoute, len(routes)),
		defaults:   append(ProviderSelection{}, defaults...),
		auxiliary:  openAI,
	}
	for _, route := range routes {
		if _, known := DefaultProviderEndpoint(route.Name); !known || result.configured[route.Name].Connection != nil {
			return nil, errors.New("AI connections must use unique registered providers")
		}
		if route.Connection == nil || route.Model != "" && !validProviderModel(route.Model) {
			return nil, fmt.Errorf("AI provider %s has an invalid connection or model", route.Name)
		}
		connection := *route.Connection
		connection.name = route.Name
		route.Connection = &connection
		result.configured[route.Name] = route
		if route.Name == "openai" && result.auxiliary == nil {
			result.auxiliary = route.Connection
		}
	}
	return result, nil
}

// WithSelection returns a provider chain for one agent or feature without changing its shared default.
func (chain *ProviderChain) WithSelection(selection ProviderSelection) (*ProviderChain, error) {
	if selection == nil {
		return chain, nil
	}
	if err := selection.Validate(); err != nil {
		return nil, err
	}
	configured := *chain
	configured.defaults = append(ProviderSelection{}, selection...)
	return &configured, nil
}

// validProviderModel enforces the persistence bounds for effective provider models.
func validProviderModel(model string) bool {
	return strings.TrimSpace(model) != "" && len(model) <= 255 && utf8.ValidString(model)
}

// Complete executes one ordinary model call through the ordered providers.
func (chain *ProviderChain) Complete(ctx context.Context, request Request) (Message, error) {
	return (&providerRun{chain: chain}).Complete(ctx, request)
}

// CompleteStream forwards deltas and allows failover only before the caller receives any text.
func (chain *ProviderChain) CompleteStream(ctx context.Context, request Request, emit func(string) error) (Message, error) {
	if emit == nil {
		return chain.Complete(ctx, request)
	}
	return (&providerRun{chain: chain}).complete(ctx, request, func(route ProviderRoute, request Request) (Message, bool, error) {
		visible := false
		message, err := route.Connection.CompleteStream(ctx, request, func(text string) error {
			visible = visible || text != ""
			return emit(text)
		})
		return message, visible, err
	})
}

// CompleteText uses only Responses-capable providers, keeping each fallback's own model.
func (chain *ProviderChain) CompleteText(ctx context.Context, input TextInput, schema *TextSchema) (Message, error) {
	routes, err := chain.directRoutes(input)
	if err != nil {
		return Message{}, err
	}
	return tryProviderRoutes(ctx, routes, func(route ProviderRoute) (Message, bool, error) {
		message, err := route.completeText(ctx, input, schema)
		return message, false, err
	})
}

// Embed uses the application's OpenAI embedding account independently of text provider order.
func (chain *ProviderChain) Embed(ctx context.Context, input EmbeddingInput) (EmbeddingResult, error) {
	if chain.auxiliary == nil {
		return EmbeddingResult{}, errors.New("AI embeddings require a configured OpenAI account")
	}
	return chain.auxiliary.Embed(ctx, input)
}

// GenerateImage uses the application's OpenAI image account independently of text provider order.
func (chain *ProviderChain) GenerateImage(ctx context.Context, input ImageInput) (ImageResult, error) {
	if chain.auxiliary == nil {
		return ImageResult{}, errors.New("AI images require a configured OpenAI account")
	}
	return chain.auxiliary.GenerateImage(ctx, input)
}

// directRoutes verifies that the complete Responses selection supports the requested processing tier.
func (chain *ProviderChain) directRoutes(input TextInput) ([]ProviderRoute, error) {
	if err := input.Providers.Validate(); err != nil {
		return nil, err
	}
	routes := chain.selectRoutes(input.Providers, input.Model, true, false)
	if len(routes) == 0 {
		return nil, errors.New("no configured AI provider supports Responses")
	}
	for _, route := range routes {
		if route.Name != "openai" && input.ServiceTier != "" && input.ServiceTier != "default" {
			return nil, errors.New("explicit AI service tiers require the OpenAI provider")
		}
	}
	return routes, nil
}

// selectRoutes applies the selection's pinned models before call and account defaults.
func (chain *ProviderChain) selectRoutes(selection ProviderSelection, model string, responses, openAIOnly bool) []ProviderRoute {
	if selection == nil {
		selection = chain.defaults
	}
	if len(selection) == 0 {
		selection = ProviderSelection{{Provider: "openai"}}
	}
	routes := make([]ProviderRoute, 0, len(selection))
	for _, choice := range selection {
		route, configured := chain.configured[choice.Provider]
		if !configured {
			continue
		}
		endpoint, _ := DefaultProviderEndpoint(route.Name)
		if (responses && !endpoint.Responses) || (openAIOnly && route.Name != "openai") {
			continue
		}
		if choice.Model != "" {
			route.Model = choice.Model
		} else if route.Name == "openai" && model != "" {
			route.Model = model
		}
		if validProviderModel(route.Model) {
			routes = append(routes, route)
		}
	}
	return routes
}

// completeText sends the selected model and omits OpenAI-only options for compatible providers.
func (route ProviderRoute) completeText(ctx context.Context, input TextInput, schema *TextSchema) (Message, error) {
	input.Model = route.Model
	return route.Connection.completeText(ctx, input, schema, route.Name == "openai")
}

// providerRun retains the accepted provider for the rest of one agent execution.
type providerRun struct {
	chain    *ProviderChain
	selected *ProviderRoute
}

// bindProviderRun gives shared provider configuration an independent selection for each agent run.
func bindProviderRun(provider Provider) Provider {
	if chain, ok := provider.(*ProviderChain); ok {
		return &providerRun{chain: chain}
	}
	return provider
}

// Complete executes an untracked agent model call with the run's provider selection.
func (run *providerRun) Complete(ctx context.Context, request Request) (Message, error) {
	return run.complete(ctx, request, func(route ProviderRoute, request Request) (Message, bool, error) {
		message, err := route.Connection.Complete(ctx, request)
		return message, false, err
	})
}

// complete pins later tool follow-ups to the provider that accepted the first model call.
func (run *providerRun) complete(ctx context.Context, request Request, invoke func(ProviderRoute, Request) (Message, bool, error)) (Message, error) {
	coding := request.needsCodingResponses()
	private := request.requiresOriginatingAccount() || request.FileSearch != nil || request.ImageGeneration != nil || coding
	responsesRequired := private || request.WebSearch != nil || request.Computer != nil || request.hasHostedContinuation()
	if run.selected != nil {
		if private && run.selected.Name != "openai" {
			if coding {
				return Message{}, errors.New("native coding tools require an OpenAI Responses connection")
			}
			return Message{}, errors.New("private AI inputs, hosted file search and image generation require OpenAI")
		}
		if endpoint, _ := DefaultProviderEndpoint(run.selected.Name); responsesRequired && !endpoint.Responses {
			return Message{}, errors.New("hosted AI tools require a Responses account")
		}
		message, _, err := invoke(*run.selected, run.selected.agentRequest(request))
		return message, err
	}
	return tryProviderRoutes(ctx, run.chain.selectRoutes(nil, request.Model, responsesRequired, private),
		func(route ProviderRoute) (Message, bool, error) {
			message, stop, err := invoke(route, route.agentRequest(request))
			if err == nil {
				run.selected = &route
			}
			return message, stop, err
		})
}

// agentRequest leaves optional compaction on OpenAI while allowing a safe ordinary fallback.
func (route ProviderRoute) agentRequest(request Request) Request {
	request.Model = route.Model
	if route.Name != "openai" {
		request.CompactAfterTokens = 0
	}
	return request
}

// tryProviderRoutes preserves the last observed result and advances only after a recoverable failure.
func tryProviderRoutes(ctx context.Context, routes []ProviderRoute, invoke func(ProviderRoute) (Message, bool, error)) (Message, error) {
	var message Message
	err := errors.New("no configured AI provider can run this request")
	for _, route := range routes {
		if ctx.Err() != nil {
			return message, ctx.Err()
		}
		var stop bool
		message, stop, err = invoke(route)
		if err == nil || stop || !providerFailoverable(err) {
			break
		}
	}
	return message, err
}

// providerFailoverable identifies availability and quota failures before any observable output.
func providerFailoverable(err error) bool {
	if budgetDenied(err) || allowanceRefused(err) || errors.Is(err, ErrContextLimitExceeded) {
		return false
	}
	var inactivity *ProviderInactivityError
	if errors.As(err, &inactivity) {
		return !inactivity.OutputStarted
	}
	var capacity *ProviderCapacityDeferred
	if errors.As(err, &capacity) || errors.Is(err, errProviderTransport) {
		return true
	}
	var failure *ProviderHTTPError
	if !errors.As(err, &failure) {
		return false
	}
	switch failure.Code {
	case "rate_limit_exceeded", "insufficient_quota", "billing_hard_limit_reached",
		"overloaded", "overloaded_error", "server_error", "service_unavailable":
		return true
	}
	return failure.Status == 408 || failure.Status == 409 || failure.Status == 429 || failure.Status >= 500
}
