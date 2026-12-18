package ai

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/queue"
)

const maxSafeTokens = 1<<53 - 1

// TokenUsage describes what the provider reported for one physical call.
// Nil dimensions remain unknown. Cost is the known full provider cost in USD.
type TokenUsage struct {
	InputTokens         *uint64  `json:"inputTokens"`
	OutputTokens        *uint64  `json:"outputTokens"`
	TotalTokens         *uint64  `json:"totalTokens"`
	CachedTokens        *uint64  `json:"cachedTokens"`
	ReasoningTokens     *uint64  `json:"reasoningTokens"`
	CacheWriteTokens    *uint64  `json:"cacheWriteTokens"`
	CostUSD             *float64 `json:"costUSD"`
	KnownCostUSD        *float64 `json:"knownCostUSD,omitempty"`
	CacheWrite12hTokens *uint64  `json:"cacheWrite12hTokens,omitempty"`
	ServiceTier         string   `json:"serviceTier,omitempty"`
	InputTextTokens     *uint64  `json:"inputTextTokens,omitempty"`
	InputImageTokens    *uint64  `json:"inputImageTokens,omitempty"`
	OutputImageTokens   *uint64  `json:"outputImageTokens,omitempty"`
	CachedTextTokens    *uint64  `json:"cachedTextTokens,omitempty"`
	CachedImageTokens   *uint64  `json:"cachedImageTokens,omitempty"`
	CostSource          string   `json:"costSource,omitempty"`
}

// RunUsage summarizes known provider observations attributed to one saved turn.
// CompleteCostUSD is nil until every recorded operation is priced.
type RunUsage struct {
	RequestID            string   `json:"requestId"`
	ProviderRequestCount uint64   `json:"providerRequestCount"`
	InputTokens          uint64   `json:"inputTokens"`
	OutputTokens         uint64   `json:"outputTokens"`
	TotalTokens          uint64   `json:"totalTokens"`
	CachedTokens         uint64   `json:"cachedTokens"`
	ReasoningTokens      uint64   `json:"reasoningTokens"`
	CacheWriteTokens     uint64   `json:"cacheWriteTokens"`
	KnownCostUSD         float64  `json:"knownCostUSD"`
	CompleteCostUSD      *float64 `json:"completeCostUSD"`
	UnpricedRequestCount uint64   `json:"unpricedRequestCount"`
}

// TextPrice supplies server-selected USD rates per million tokens.
// A nil cached-input rate uses the ordinary input rate. Cache writes require an explicit rate.
type TextPrice struct {
	Input       float64
	Output      float64
	CachedInput *float64
	CacheWrite  *float64
}

// Estimate prices one measured text request and leaves unknown measurements unpriced.
// Reasoning tokens reported within output are already included in that output count.
func (price TextPrice) Estimate(usage TokenUsage) *float64 {
	if usage.InputTokens == nil || usage.OutputTokens == nil || *usage.InputTokens > maxSafeTokens ||
		*usage.OutputTokens > maxSafeTokens || *usage.InputTokens+*usage.OutputTokens == 0 ||
		!validUSD(price.Input) || !validUSD(price.Output) {
		return nil
	}
	cached, written := uint64(0), uint64(0)
	if count := tokenValue(usage.CachedTokens); count != nil {
		cached = min(*count, *usage.InputTokens)
	}
	if count := tokenValue(usage.CacheWriteTokens); count != nil {
		written = min(*count, *usage.InputTokens-cached)
	}
	if written > 0 && price.CacheWrite == nil {
		return nil
	}
	cacheRate, writeRate := price.Input, price.Input
	if price.CachedInput != nil {
		cacheRate = *price.CachedInput
	}
	if price.CacheWrite != nil {
		writeRate = *price.CacheWrite
	}
	if !validUSD(cacheRate) || !validUSD(writeRate) {
		return nil
	}
	return roundedUSD((float64(*usage.InputTokens-cached-written)*price.Input + float64(cached)*cacheRate +
		float64(written)*writeRate + float64(*usage.OutputTokens)*price.Output) / 1_000_000)
}

// tokenValue keeps invalid provider counts out of stored accounting without failing model output.
func tokenValue(count *uint64) *uint64 {
	if count == nil || *count > maxSafeTokens {
		return nil
	}
	return count
}

// validUSD applies the range supported by the persisted fixed-precision amount.
func validUSD(amount float64) bool {
	return amount >= 0 && amount < 1_000_000_000_000
}

// roundedUSD rounds a usable amount to the precision shared by the edition summaries.
func roundedUSD(amount float64) *float64 {
	if !validUSD(amount) {
		return nil
	}
	value := math.Round(amount*100_000_000) / 100_000_000
	if !validUSD(value) {
		return nil
	}
	return &value
}

// Usage totals a saved turn and its same-actor, same-scope descendants. Text is counted
// from physical attempts, while images and embeddings retain their measurements on the request.
func (store *ConversationStore) Usage(ctx context.Context, scope ConversationScope, conversationID, requestID string) (RunUsage, error) {
	if err := scope.validate(); err != nil {
		return RunUsage{}, err
	}
	if !db.ValidID(conversationID) || !db.ValidID(requestID) {
		return RunUsage{}, ErrConversationUnavailable
	}
	var usage RunUsage
	err := store.pool.QueryRowContext(ctx, `WITH RECURSIVE lineage(id) AS (
		SELECT r.id FROM db3_go_ai_requests r JOIN db3_go_ai_conversations c ON c.id=r.conversation_id
		WHERE r.id=? AND c.id=? AND c.user_id=? AND c.scope_id=? AND c.agent=?
		UNION DISTINCT
		SELECT r.id FROM lineage l JOIN db3_go_ai_requests r ON r.parent_request_id=l.id
		LEFT JOIN db3_go_ai_conversations c ON c.id=r.conversation_id
		WHERE COALESCE(r.direct_user,c.user_id)=? AND COALESCE(r.direct_scope,c.scope_id)=?
	), observations AS (
		SELECT p.id,p.input_tokens,p.output_tokens,p.total_tokens,p.cached_tokens,p.reasoning_tokens,
			p.cache_write_tokens,p.known_cost_usd,p.cost_usd
		FROM lineage l JOIN db3_go_ai_provider_attempts p ON p.request_id=l.id
		UNION ALL
		SELECT r.id,CAST(JSON_VALUE(r.direct_usage,'$.inputTokens') AS UNSIGNED),
			CAST(JSON_VALUE(r.direct_usage,'$.outputTokens') AS UNSIGNED),
			CAST(JSON_VALUE(r.direct_usage,'$.totalTokens') AS UNSIGNED),
			CAST(JSON_VALUE(r.direct_usage,'$.cachedTokens') AS UNSIGNED),
			CAST(JSON_VALUE(r.direct_usage,'$.reasoningTokens') AS UNSIGNED),
			CAST(JSON_VALUE(r.direct_usage,'$.cacheWriteTokens') AS UNSIGNED),
			CAST(JSON_VALUE(r.direct_usage,'$.knownCostUSD') AS DECIMAL(20,8)),
			CAST(JSON_VALUE(r.direct_usage,'$.costUSD') AS DECIMAL(20,8))
		FROM lineage l JOIN db3_go_ai_requests r ON r.id=l.id
		WHERE r.direct_operation IN (?,?) AND r.status IN ('completed','failed')
	)
	SELECT r.id,COUNT(p.id),COALESCE(SUM(p.input_tokens),0),
		COALESCE(SUM(p.output_tokens),0),COALESCE(SUM(p.total_tokens),0),COALESCE(SUM(p.cached_tokens),0),
		COALESCE(SUM(p.reasoning_tokens),0),COALESCE(SUM(p.cache_write_tokens),0),
		COALESCE(SUM(COALESCE(p.known_cost_usd,p.cost_usd)),0),COUNT(p.id)-COUNT(p.cost_usd)
		FROM lineage r LEFT JOIN observations p ON TRUE WHERE r.id=? GROUP BY r.id`,
		requestID, conversationID, scope.User, scope.Scope, scope.Agent, scope.User, scope.Scope,
		embeddingOperation, imageOperation, requestID).Scan(
		&usage.RequestID, &usage.ProviderRequestCount, &usage.InputTokens, &usage.OutputTokens,
		&usage.TotalTokens, &usage.CachedTokens, &usage.ReasoningTokens, &usage.CacheWriteTokens,
		&usage.KnownCostUSD, &usage.UnpricedRequestCount,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return RunUsage{}, ErrConversationUnavailable
	}
	if err != nil {
		return RunUsage{}, err
	}
	if usage.ProviderRequestCount > 0 && usage.UnpricedRequestCount == 0 {
		total := usage.KnownCostUSD
		usage.CompleteCostUSD = &total
	}
	return usage, nil
}

type recordedProvider struct {
	Provider
	store        *ConversationStore
	turn         conversationTurn
	scope        ConversationScope
	lease        *queue.Lease
	windowTokens uint32
	stream       *agentStream
}

// Complete admits an audit row before dispatch and saves the observed result even when the turn is stopped.
// The row can record an old writer's actual usage. Only the active writer can publish conversation output.
func (provider recordedProvider) Complete(ctx context.Context, request Request) (Message, error) {
	if run, ok := provider.Provider.(*providerRun); ok {
		return run.complete(ctx, request, func(route ProviderRoute, request Request) (Message, bool, error) {
			return provider.completeAttempt(ctx, request, route.Connection, route.Name)
		})
	}
	name := ""
	if _, ok := provider.Provider.(*ChatProvider); ok {
		name = "openai"
	}
	message, _, err := provider.completeAttempt(ctx, request, provider.Provider, name)
	return message, err
}

// completeAttempt wraps one provider's call with its own durable observation and stream boundary.
func (provider recordedProvider) completeAttempt(ctx context.Context, request Request, target Provider, name string) (Message, bool, error) {
	id, err := provider.store.beginProviderAttempt(ctx, provider.turn, request, provider.lease, name)
	if err != nil {
		return Message{}, true, err
	}
	if err := ctx.Err(); err != nil {
		// The provider was never called, so this reserved row must not count as a billed attempt.
		cleanup, release := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer release()
		_, failure := provider.store.pool.ExecContext(cleanup, "DELETE FROM db3_go_ai_provider_attempts WHERE id=? AND status='pending'", id)
		return Message{}, true, errors.Join(err, failure)
	}
	var visible bool
	if request.CompactAfterTokens != 0 || len(request.checkpoint) != 0 {
		request.onCompacting = func() error {
			visible = true
			return provider.reportContext(ctx, request.Model, ContextCompacting, nil)
		}
	}
	if provider.stream != nil {
		target = streamProvider{Provider: target, stream: provider.stream, itemID: id, visible: &visible}
	}
	callContext := WithProviderBudgetAttribution(ctx, ProviderBudgetAttribution{
		Operation: "agents.run.stream", RequestID: id, RootRequestID: provider.turn.requestID,
		User: provider.scope.User, Scope: provider.scope.Scope,
	})
	callContext = context.WithValue(callContext, allowanceAgentKey{}, provider.scope.Agent)
	callContext, audit := withProviderRateLimitAudit(callContext)
	result, failure := target.Complete(callContext, request)
	result.DisplayID = id
	observed, release := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer release()
	var capacity *ProviderCapacityDeferred
	if budgetDenied(failure) || allowanceRefused(failure) || errors.As(failure, &capacity) {
		// A local refusal happened before HTTP dispatch. The audit placeholder has no provider usage.
		_, err := provider.store.pool.ExecContext(observed, "DELETE FROM db3_go_ai_provider_attempts WHERE id=? AND status='pending'", id)
		return result, visible || err != nil, errors.Join(failure, err)
	}
	if err := provider.store.finishProviderAttempt(observed, id, result.Usage, audit, failure); err != nil {
		return result, true, errors.Join(failure, err)
	}
	if failure != nil {
		return result, visible, failure
	}
	status := ContextMeasured
	var input *uint64
	if len(result.compaction) != 0 {
		status = ContextCompacted
	} else if result.Usage != nil {
		input = result.Usage.InputTokens
	}
	return result, true, provider.reportContext(ctx, request.Model, status, input)
}

// beginProviderAttempt uses one atomic insert to verify the active conversation writer.
func (store *ConversationStore) beginProviderAttempt(ctx context.Context, turn conversationTurn, request Request, lease *queue.Lease, name string) (string, error) {
	if len(request.Model) == 0 || len(request.Model) > 255 {
		return "", errors.New("AI model name exceeds the tracking limit")
	}
	id, err := db.NewID()
	if err != nil {
		return "", err
	}
	type executor interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}
	var connection executor = store.pool
	var transaction *sql.Tx
	if lease != nil {
		// One transaction admits the audit row only while the worker's queue lease still owns the run.
		delivery, err := store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return "", err
		}
		transaction = delivery.SQL()
		defer transaction.Rollback()
		if _, err := lockQueuedWriter(ctx, delivery, turn, *lease); err != nil {
			return "", err
		}
		connection = transaction
	}
	instructions, tools := consolePrompt(request)
	result, err := connection.ExecContext(ctx, `INSERT INTO db3_go_ai_provider_attempts(id,request_id,provider,model,status,started_at,instructions,tool_names)
		SELECT ?,r.id,NULLIF(?,''),?,'pending',UTC_TIMESTAMP(6),?,? FROM db3_go_ai_requests r
		JOIN db3_go_ai_conversations c ON c.id=r.conversation_id
		WHERE r.id=? AND c.id=? AND c.active_request=r.id AND r.status='running'
		AND (c.lease_until IS NULL OR c.lease_until>UTC_TIMESTAMP(6))`,
		id, name, request.Model, instructions, tools, turn.requestID, turn.conversationID)
	if err != nil {
		return "", err
	}
	if count, err := result.RowsAffected(); err != nil || count != 1 {
		return "", errors.Join(ErrConversationLeaseLost, err)
	}
	if transaction != nil {
		return id, transaction.Commit()
	}
	return id, nil
}

// finishProviderAttempt writes usage and the response snapshot without needing a live conversation lease.
func (store *ConversationStore) finishProviderAttempt(ctx context.Context, id string, reported *TokenUsage, audit *providerRateLimitAudit, failure error) error {
	snapshot, err := providerRateLimitJSON(audit)
	if err != nil {
		return &GenerationTrackingError{Stage: "provider settlement"}
	}
	usage := TokenUsage{}
	if reported != nil {
		usage = *reported
	}
	var cost *float64
	if usage.CostUSD != nil {
		cost = roundedUSD(*usage.CostUSD)
	}
	known := cost
	if usage.KnownCostUSD != nil {
		known = roundedUSD(*usage.KnownCostUSD)
	}
	status := "completed"
	code := runFailureCode(failure)
	var httpStatus *int
	if failure != nil {
		status = "failed"
		var wire *ProviderHTTPError
		if errors.As(failure, &wire) {
			code = wire.Code
			httpStatus = &wire.Status
		}
	}
	result, err := store.pool.ExecContext(ctx, `UPDATE db3_go_ai_provider_attempts SET status=?,input_tokens=?,output_tokens=?,
		total_tokens=?,cached_tokens=?,reasoning_tokens=?,cache_write_tokens=?,cost_usd=?,known_cost_usd=?,error_code=NULLIF(?,''),http_status=?,
		rate_limit_snapshot=?,finished_at=UTC_TIMESTAMP(6)
		WHERE id=? AND status='pending'`, status, tokenValue(usage.InputTokens), tokenValue(usage.OutputTokens), tokenValue(usage.TotalTokens),
		tokenValue(usage.CachedTokens), tokenValue(usage.ReasoningTokens), tokenValue(usage.CacheWriteTokens), cost, known, code, httpStatus, snapshot, id)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return &GenerationTrackingError{Stage: "provider settlement"}
	}
	return nil
}

// readCount accepts optional exact integer usage from an otherwise usable provider response.
func readCount(raw json.RawMessage) *uint64 {
	var count *uint64
	if json.Unmarshal(raw, &count) != nil {
		return nil
	}
	return tokenValue(count)
}
