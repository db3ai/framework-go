package ai

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/db3ai/framework-go/billing"
)

// RunCreditsExhaustedCode identifies a provider call refused by a run's wallet.
const RunCreditsExhaustedCode = "credits_exhausted"

// RunCreditLimitCode identifies a provider call refused by an individual run limit.
const RunCreditLimitCode = AllowanceExceededCode

const (
	defaultCreditOutputTokens = 16_384
	minimumCreditOutputTokens = 256
)

type agentCreditBudgetKey struct{}

type agentCreditRefusal string

// ErrRunCreditsExhausted reports a refused hold before an outbound provider request.
const ErrRunCreditsExhausted agentCreditRefusal = RunCreditsExhaustedCode

// ErrRunCreditLimit reports a provider request that would exceed the agent's credit limit.
const ErrRunCreditLimit agentCreditRefusal = RunCreditLimitCode

// Error returns a stable public message without payer or provider details.
func (refusal agentCreditRefusal) Error() string {
	return creditRefusalMessage(string(refusal))
}

// creditRefusalMessage supplies the same message after reloading a saved failure.
func creditRefusalMessage(code string) string {
	if code == RunCreditLimitCode {
		return "This AI run reached its credit limit."
	}
	return "Not enough AI credits."
}

// agentCreditBudget holds for measured work, outstanding calls and unconfirmed dispatch
// within this worker attempt. The wallet reservation itself survives worker replacement.
type agentCreditBudget struct {
	policy  *AgentCredits
	store   *ConversationStore
	turn    conversationTurn
	scope   ConversationScope
	wallet  billing.Wallet
	mu      sync.Mutex
	pending float64
	unknown float64
}

// settleDirect charges saved measurements after the outcome is durable.
func (budget *agentCreditBudget) settleDirect(ctx context.Context) *uint32 {
	cleanup, release := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer release()
	usage, err := budget.store.Usage(cleanup, budget.scope, budget.turn.conversationID, budget.turn.requestID)
	if err == nil {
		var total uint32
		total, err = budget.policy.settle(cleanup, budget.wallet, budget.scope.Agent, budget.turn.requestID, usage.KnownCostUSD)
		if err == nil {
			return &total
		}
	}
	slog.WarnContext(cleanup, "Direct AI credit settlement deferred", "requestId", budget.turn.requestID)
	return nil
}

// reserve prices the prepared request and updates the run's hold before HTTP dispatch.
func (budget *agentCreditBudget) reserve(ctx context.Context, input ProviderBudgetInput) (*ProviderBudgetReservation, error) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(input.Request, &body); err != nil {
		return nil, err
	}
	field, text := creditOutputField(body, input.Endpoint)
	var requested uint64
	_ = json.Unmarshal(body[field], &requested)
	output := requested
	if output == 0 {
		output = defaultCreditOutputTokens
	}
	var tier string
	_ = json.Unmarshal(body["service_tier"], &tier)
	if tier == "" || tier == "auto" {
		tier = "default"
	}
	// Keep the pinned edition's approximate input size in UTF-16 units for the quote.
	var inputTokens uint64
	for _, character := range string(input.Request) {
		inputTokens++
		if character > 0xffff {
			inputTokens++
		}
	}
	inputTokens = (inputTokens + 3) / 4
	price, priced := pinnedRates.Models[canonicalPricedModel(input.Model)]
	now := time.Now()
	quote := func(outputTokens uint64) float64 {
		if !priced {
			return 0
		}
		return valueOr(price.estimate(TokenUsage{InputTokens: &inputTokens, OutputTokens: &outputTokens}, tier, now), 0)
	}

	budget.mu.Lock()
	defer budget.mu.Unlock()
	usage, err := budget.store.Usage(ctx, budget.scope, budget.turn.conversationID, budget.turn.requestID)
	if err != nil {
		return nil, err
	}
	service := budget.policy.Credits
	spent, err := service.ForCost(budget.wallet.Bucket, (usage.KnownCostUSD+budget.pending+budget.unknown)*100)
	if err != nil {
		return nil, err
	}
	worstUSD := quote(output)
	cost, err := service.ForCost(budget.wallet.Bucket, worstUSD*100)
	if err != nil {
		return nil, err
	}
	if limit := budget.policy.MaxPerRun; limit != 0 {
		if spent >= limit {
			return nil, ErrRunCreditLimit
		}
		room := limit - spent
		for output > minimumCreditOutputTokens && cost > room {
			output = max(minimumCreditOutputTokens, output/2)
			worstUSD = quote(output)
			cost, err = service.ForCost(budget.wallet.Bucket, worstUSD*100)
			if err != nil {
				return nil, err
			}
		}
		if cost > room {
			return nil, ErrRunCreditLimit
		}
	}
	var replacement json.RawMessage
	if text && output != requested {
		body[field], err = json.Marshal(output)
		if err != nil {
			return nil, err
		}
		replacement, err = json.Marshal(body)
		if err != nil {
			return nil, err
		}
	}
	total := max(uint64(1), uint64(spent)+uint64(cost))
	if total > math.MaxUint32 {
		return nil, ErrRunCreditLimit
	}
	_, err = service.Hold(ctx, budget.wallet, billing.CreditHold{
		Key: "ai-run:" + budget.turn.requestID, Credits: uint32(total), Until: now.Add(time.Hour),
	})
	if errors.Is(err, billing.ErrCreditsExhausted) {
		return nil, ErrRunCreditsExhausted
	}
	if err != nil {
		return nil, err
	}
	budget.pending += worstUSD
	return &ProviderBudgetReservation{Request: replacement, Settle: budget.observe(worstUSD)}, nil
}

// creditOutputField preserves the token limit field used by the selected transport.
func creditOutputField(body map[string]json.RawMessage, endpoint string) (string, bool) {
	if _, chat := body["messages"]; chat {
		if _, present := body["max_completion_tokens"]; !present {
			if _, compatible := body["max_tokens"]; compatible {
				return "max_tokens", true
			}
		}
		return "max_completion_tokens", true
	}
	return "max_output_tokens", strings.HasSuffix(endpoint, "/responses")
}

// observe retains the worst-case cost of a dispatched call when usage did not arrive.
func (budget *agentCreditBudget) observe(worstUSD float64) func(context.Context, ProviderBudgetResult) error {
	return func(_ context.Context, result ProviderBudgetResult) error {
		budget.mu.Lock()
		defer budget.mu.Unlock()
		budget.pending = max(0, budget.pending-worstUSD)
		if !result.BeforeDispatch && (result.Status == nil || result.Uncertain) {
			var payload struct{ Usage map[string]json.RawMessage }
			if json.Unmarshal(result.Payload, &payload) != nil || len(payload.Usage) == 0 {
				budget.unknown += worstUSD
			}
		}
		return nil
	}
}
