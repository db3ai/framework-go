package ai

import (
	"context"
	"database/sql"
	"strings"

	"github.com/db3ai/framework-go/billing"
)

// CreditsExhaustedCode identifies an AI submission refused by its prepaid wallet.
const CreditsExhaustedCode = "ai_credits_exhausted"

// AgentCredits enables prepaid accounting for durable direct and queued agents.
type AgentCredits struct {
	Credits *billing.Credits
	// Wallet selects a payer using trusted conversation scope. It must be deterministic
	// and run without database access because admission already owns a transaction.
	Wallet func(ConversationScope) (billing.Wallet, bool)
	// MaxPerRun caps the quoted credits for each run. Zero uses the wallet balance.
	MaxPerRun uint32
	// StartsWithoutCredits selects trusted cleanup runs that may start without prepaid
	// credits. They skip built-in holds and settle their saved provider usage, including
	// debt. The selector must be deterministic and must not use the database.
	StartsWithoutCredits func(ConversationScope) bool
}

// QueuedCredits retains the original name for the shared agent credit policy.
type QueuedCredits = AgentCredits

// startsWithoutCredits applies the app's trusted cleanup policy to the admitted scope.
func (policy *AgentCredits) startsWithoutCredits(scope ConversationScope) bool {
	return policy.StartsWithoutCredits != nil && policy.StartsWithoutCredits(scope)
}

// admit checks spendable credits only while admitting a new authorized submission.
func (policy *AgentCredits) admit(ctx context.Context, tx *sql.Tx, scope ConversationScope) error {
	if policy.startsWithoutCredits(scope) {
		return nil
	}
	wallet, paid := policy.Wallet(scope)
	if !paid {
		return nil
	}
	return policy.admitWallet(ctx, tx, wallet)
}

// admitWallet checks the selected payer's spendable credits in the admission transaction.
func (policy *AgentCredits) admitWallet(ctx context.Context, tx *sql.Tx, wallet billing.Wallet) error {
	allowed, err := policy.Credits.CanStartInTransaction(ctx, tx, wallet)
	if err == nil && !allowed {
		return billing.ErrCreditsExhausted
	}
	return err
}

// settle raises the stable root receipt to the cumulative known provider cost.
func (policy *AgentCredits) settle(ctx context.Context, wallet billing.Wallet, agent, requestID string, knownUSD float64) (uint32, error) {
	total, err := policy.Credits.ForCost(wallet.Bucket, knownUSD*100)
	if err != nil {
		return 0, err
	}
	source, _, _ := strings.Cut(agent, ".")
	if source == "" {
		source = agent
	}
	_, err = policy.Credits.Settle(ctx, wallet, "ai-run:"+requestID, source, total)
	return total, err
}
