package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
	"github.com/go-sql-driver/mysql"
)

// ErrStructuredText identifies provider output that failed local decoding or validation.
var ErrStructuredText = errors.New("AI structured output does not match the requested schema")

var textSchemaName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// TextInput carries one direct prompt and its optional model and output limits.
type TextInput struct {
	Instructions    string `json:"instructions"`
	Input           string `json:"input"`
	Model           string `json:"model"`
	MaxOutputTokens uint64 `json:"max_output_tokens,omitempty"`
	ServiceTier     string `json:"service_tier,omitempty"`
	// Providers optionally overrides the app's registered provider order and per-attempt models.
	Providers ProviderSelection `json:"provider_selection,omitempty"`
}

// TextSchema gives the provider a JSON Schema and requires the caller's local validator.
type TextSchema struct {
	Name     string                      `json:"name"`
	Schema   json.RawMessage             `json:"schema"`
	Validate func(json.RawMessage) error `json:"-"`
}

// TextOptions select the trusted audit owner, conversation and optional request lineage.
type TextOptions struct {
	GenerationOptions
	Agent           string
	ConversationID  string
	ParentRequestID string
	Title           string
	Metadata        map[string]any
}

// TextResult preserves the raw response and its optional durable identities.
type TextResult struct {
	Text           string  `json:"text"`
	RequestID      *string `json:"aiRequestId"`
	ResponseID     *string `json:"aiResponseId"`
	ConversationID *string `json:"conversationId"`
}

// TextProvider executes one direct request without loading the stored transcript.
type TextProvider interface {
	CompleteText(context.Context, TextInput, *TextSchema) (Message, error)
}

// TextService composes direct model calls with the application's conversation and request store.
type TextService struct {
	store    *ConversationStore
	provider TextProvider
	model    string
}

// NewTextService uses the existing conversation store and an application-selected default model.
func NewTextService(store *ConversationStore, provider TextProvider, model string) (*TextService, error) {
	if store == nil || provider == nil || strings.TrimSpace(model) == "" || len(model) > 255 || !utf8.ValidString(model) {
		return nil, errors.New("AI text generation requires a conversation store, provider and valid default model")
	}
	return &TextService{store: store, provider: provider, model: model}, nil
}

// GenerateText returns a direct response without requiring the caller to consume audit IDs.
func (service *TextService) GenerateText(ctx context.Context, input TextInput, options TextOptions) (string, error) {
	result, err := service.GenerateTextWithResponse(ctx, input, options)
	return result.Text, err
}

// GenerateTextWithResponse calls the provider with only the supplied prompt and instructions.
func (service *TextService) GenerateTextWithResponse(ctx context.Context, input TextInput, options TextOptions) (TextResult, error) {
	return service.generate(ctx, input, options, nil)
}

// GenerateStructured records the completed provider call before validating its output locally.
func (service *TextService) GenerateStructured(ctx context.Context, input TextInput, schema TextSchema, options TextOptions) (json.RawMessage, TextResult, error) {
	if !schema.valid() {
		return nil, TextResult{}, errors.New("AI structured generation requires a named JSON schema and local validator")
	}
	result, err := service.generate(ctx, input, options, &schema)
	if err != nil {
		return nil, result, err
	}
	raw := json.RawMessage(result.Text)
	if err := schema.validateOutput(raw); err != nil {
		return nil, result, err
	}
	return raw, result, nil
}

// valid requires an authored provider schema and an independent local validator.
func (schema TextSchema) valid() bool {
	return textSchemaName.MatchString(schema.Name) && schema.Validate != nil && object(schema.Schema)
}

// validateOutput keeps provider text out of error diagnostics.
func (schema TextSchema) validateOutput(raw json.RawMessage) error {
	if !json.Valid(raw) || schema.Validate(raw) != nil {
		return ErrStructuredText
	}
	return nil
}

// wireFormat supplies the same strict schema to direct text and agent requests.
func (schema TextSchema) wireFormat() map[string]any {
	return map[string]any{"name": schema.Name, "schema": schema.Schema, "strict": true}
}

// responsesFormat declares the Responses API's structured output envelope.
func (schema TextSchema) responsesFormat() map[string]any {
	format := schema.wireFormat()
	format["type"] = "json_schema"
	return map[string]any{"format": format}
}

// generate enforces stable admission before provider work and settles independently of client cancellation.
func (service *TextService) generate(ctx context.Context, input TextInput, options TextOptions, schema *TextSchema) (TextResult, error) {
	if input.Model == "" {
		input.Model = service.model
	}
	input, err := input.normalized()
	if err != nil {
		return TextResult{}, err
	}
	var routes []ProviderRoute
	if chain, ok := service.provider.(*ProviderChain); ok {
		routes, err = chain.directRoutes(input)
		if err != nil {
			return TextResult{}, err
		}
	} else if input.Providers != nil {
		return TextResult{}, errors.New("an AI provider selection requires configured provider connections")
	}
	operation := directTextOperation(schema)
	attribution := ProviderBudgetAttribution{Operation: operation, User: options.User, Scope: options.Scope}
	options.ParentRequestID, err = toolRequestParent(ctx, options.ParentRequestID, options.User, options.Scope, options.Untracked)
	if err != nil {
		return TextResult{}, err
	}
	if options.Untracked {
		if options.RequestID != "" || options.ParentRequestID != "" {
			return TextResult{}, errors.New("an AI request identity or parent requires tracking")
		}
		ctx = withAllowanceDetails(ctx, allowanceDetails{usage: options.Usage, metadata: options.Metadata})
		message, err := service.provider.CompleteText(WithProviderBudgetAttribution(ctx, attribution), input, schema)
		return TextResult{Text: message.Text}, err
	}
	if options.Agent == "" {
		options.Agent = "DirectText"
		if schema != nil {
			options.Agent = schema.Name
		}
	}
	scope := ConversationScope{User: options.User, Scope: options.Scope, Agent: options.Agent}
	if err := scope.validate(); err != nil {
		return TextResult{}, err
	}
	admission, err := service.admit(ctx, scope, options, operation, input, schema)
	if err != nil {
		return TextResult{}, err
	}
	attribution.RootRequestID = options.ParentRequestID
	if attribution.RootRequestID == "" {
		attribution.RootRequestID = admission.requestID
	}
	ctx = withAllowanceDetails(ctx, allowanceDetails{requestID: admission.requestID, usage: options.Usage, metadata: options.Metadata})
	ctx = WithProviderBudgetAttribution(ctx, attribution)
	var message Message
	var failure error
	if routes != nil {
		message, failure = tryProviderRoutes(ctx, routes, func(route ProviderRoute) (Message, bool, error) {
			return service.completeAttempt(ctx, admission, route.Name, route.Model, input.Instructions, func(callContext context.Context) (Message, error) {
				return route.completeText(callContext, input, schema)
			})
		})
	} else {
		name := ""
		if _, ok := service.provider.(*ChatProvider); ok {
			name = "openai"
		}
		message, _, failure = service.completeAttempt(ctx, admission, name, input.Model, input.Instructions, func(callContext context.Context) (Message, error) {
			return service.provider.CompleteText(callContext, input, schema)
		})
	}
	result := TextResult{Text: message.Text, RequestID: &admission.requestID, ResponseID: &admission.requestID, ConversationID: &admission.conversationID}
	settlement, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	if err := service.settle(settlement, scope, admission, message, failure); err != nil {
		return result, errors.Join(failure, &GenerationTrackingError{Stage: "settlement"})
	}
	return result, failure
}

// directTextOperation gives plain and schema-validated text calls their stable operation names.
func directTextOperation(schema *TextSchema) string {
	if schema != nil {
		return "responses.create.structured"
	}
	return "responses.create"
}

// normalized validates direct prompt and model settings before any durable or external activity.
func (input TextInput) normalized() (TextInput, error) {
	if strings.TrimSpace(input.Input) == "" || !utf8.ValidString(input.Input) || !utf8.ValidString(input.Instructions) ||
		strings.TrimSpace(input.Model) == "" || len(input.Model) > 255 || !utf8.ValidString(input.Model) ||
		input.MaxOutputTokens > (1<<53)-1 {
		return TextInput{}, errors.New("AI direct text input or output limits are invalid")
	}
	switch input.ServiceTier {
	case "":
		input.ServiceTier = "default"
	case "default", "flex", "priority", "auto", "fast", "ultrafast":
	default:
		return TextInput{}, errors.New("AI text service tier is invalid")
	}
	return input, nil
}

// admit saves the request and both inputs under one short conversation transaction.
func (service *TextService) admit(ctx context.Context, scope ConversationScope, options TextOptions, operation string, input TextInput, schema *TextSchema) (conversationTurn, error) {
	request := options.RequestID
	var err error
	if request == "" {
		request, err = db.NewID()
	}
	if err != nil || !db.ValidID(request) || utf8.RuneCountInString(options.Title) > 255 ||
		!utf8.ValidString(options.Title) || (options.ParentRequestID != "" && !db.ValidID(options.ParentRequestID)) {
		return conversationTurn{}, errors.New("AI text tracking identity or title is invalid")
	}
	raw, err := json.Marshal(struct {
		TextInput
		Schema   *TextSchema    `json:"schema,omitempty"`
		Metadata map[string]any `json:"metadata,omitempty"`
	}{TextInput: input, Schema: schema, Metadata: options.Metadata})
	if err != nil {
		return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
	}
	tx, err := service.store.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
	}
	defer tx.Rollback()
	state, err := lockConversation(ctx, tx, scope, options.ConversationID)
	if errors.Is(err, ErrConversationUnavailable) {
		return conversationTurn{}, err
	}
	if err != nil {
		return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
	}
	if options.ParentRequestID != "" {
		err = requireRequestOwner(ctx, tx, options.ParentRequestID, scope.User, scope.Scope)
		if errors.Is(err, ErrConversationUnavailable) {
			return conversationTurn{}, ErrConversationUnavailable
		}
		if err != nil {
			return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
		}
	}
	if options.ConversationID == "" && (options.Title != "" || options.Metadata != nil) {
		metadata, err := json.Marshal(options.Metadata)
		if err != nil {
			return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
		}
		if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET title=NULLIF(?,''),metadata=? WHERE id=?`,
			options.Title, metadata, state.id); err != nil {
			return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO db3_go_ai_requests
		(id,conversation_id,status,input_sequence,created_at,started_at,direct_operation,direct_user,direct_scope,direct_input,parent_request_id)
		VALUES (?,?,'pending',?,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6),?,?,?,?,NULLIF(?,''))`,
		request, state.id, state.sequence+2, operation, scope.User, scope.Scope, raw, options.ParentRequestID)
	if err != nil {
		var failure *mysql.MySQLError
		if errors.As(err, &failure) && failure.Number == 1062 {
			return conversationTurn{}, ErrGenerationAlreadyAdmitted
		}
		return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
	}
	turn := conversationTurn{conversationID: state.id, requestID: request}
	sequence, err := writeConversationMessages(ctx, tx, turn, state.sequence,
		[]Message{{Role: "system", Text: input.Instructions}, {Role: "user", Text: input.Input}})
	if err != nil {
		return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
	}
	if err := updateTextSequence(ctx, tx, state.id, sequence); err != nil {
		return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
	}
	if err := tx.Commit(); err != nil {
		return conversationTurn{}, &GenerationTrackingError{Stage: "admission"}
	}
	service.store.notifyCommitted(ctx, state.id)
	return turn, nil
}

// completeAttempt persists one provider observation before a fallback can start.
func (service *TextService) completeAttempt(ctx context.Context, turn conversationTurn, provider, model, instructions string, invoke func(context.Context) (Message, error)) (Message, bool, error) {
	id, err := db.NewID()
	if err != nil {
		return Message{}, true, &GenerationTrackingError{Stage: "provider admission"}
	}
	result, err := service.store.pool.ExecContext(ctx, `INSERT INTO db3_go_ai_provider_attempts
		(id,request_id,provider,model,status,started_at,instructions)
		SELECT ?,id,NULLIF(?,''),?,'pending',UTC_TIMESTAMP(6),? FROM db3_go_ai_requests
		WHERE id=? AND conversation_id=? AND status='pending'`,
		id, provider, model, instructions, turn.requestID, turn.conversationID)
	if err != nil {
		return Message{}, true, &GenerationTrackingError{Stage: "provider admission"}
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		return Message{}, true, &GenerationTrackingError{Stage: "provider admission"}
	}
	var message Message
	failure := ctx.Err()
	dispatched := failure == nil
	attemptContext, audit := withProviderRateLimitAudit(ctx)
	if dispatched {
		attribution, _ := ctx.Value(budgetAttributionKey{}).(ProviderBudgetAttribution)
		attribution.RequestID = id
		message, failure = invoke(WithProviderBudgetAttribution(attemptContext, attribution))
	}
	settlement, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	var capacity *ProviderCapacityDeferred
	if !dispatched || budgetDenied(failure) || allowanceRefused(failure) || errors.As(failure, &capacity) {
		_, err = service.store.pool.ExecContext(settlement, "DELETE FROM db3_go_ai_provider_attempts WHERE id=? AND status='pending'", id)
	} else {
		err = service.store.finishProviderAttempt(settlement, id, message.Usage, audit, failure)
	}
	if err != nil {
		return message, true, errors.Join(failure, &GenerationTrackingError{Stage: "provider settlement"})
	}
	return message, false, failure
}

// settle closes the logical request and appends only the final confirmed output.
func (service *TextService) settle(ctx context.Context, scope ConversationScope, admission conversationTurn, message Message, failure error) error {
	tx, err := service.store.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := lockConversation(ctx, tx, scope, admission.conversationID)
	if err != nil {
		return err
	}
	var output any
	if failure == nil {
		output = map[string]string{"text": message.Text}
		sequence, err := writeConversationMessages(ctx, tx, admission, state.sequence,
			[]Message{{Role: "assistant", Text: message.Text}})
		if err != nil {
			return err
		}
		if err = updateTextSequence(ctx, tx, state.id, sequence); err != nil {
			return err
		}
	}
	if err := finishGeneration(ctx, tx, admission.requestID, message.Usage, output, nil, failure); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	service.store.notifyCommitted(ctx, state.id)
	return nil
}

// updateTextSequence publishes the last committed transcript position without changing agent leases.
func updateTextSequence(ctx context.Context, tx *sql.Tx, conversation string, sequence uint64) error {
	_, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET last_sequence=?,updated_at=UTC_TIMESTAMP(6) WHERE id=?`, sequence, conversation)
	return err
}
