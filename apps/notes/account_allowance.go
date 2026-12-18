package notes

import (
	"context"
	"errors"
	"strings"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/billing"
)

// NoteAccountAllowance checks the account wallet shared by all notes before provider work.
// An explicitly priced operation consumes credits once under its logical request receipt.
func NoteAccountAllowance(credits *billing.Credits) ai.AllowanceChecker {
	if credits == nil {
		return nil
	}
	return func(ctx context.Context, input ai.AllowanceCheckInput) error {
		if input.User == "" {
			if input.Usage == nil {
				return nil
			}
			return errors.New("an account is required for priced Notes AI work")
		}
		wallet := billing.Wallet{OwnerID: input.User, Wallet: "notes-ai", Bucket: "ai"}
		if input.Usage == nil {
			allowed, err := credits.CanStart(ctx, wallet)
			if err == nil && !allowed {
				return ai.ErrAllowanceExceeded
			}
			return err
		}
		wallet.Bucket = input.Usage.Bucket
		key := strings.TrimSpace(input.Usage.IdempotencyKey)
		if key == "" && input.RequestID != "" {
			key = "ai-request:" + input.RequestID
		}
		if key == "" {
			return errors.New("priced Notes AI work requires a saved request or an explicit key")
		}
		_, err := credits.SpendForAdmission(ctx, wallet, billing.CreditSpend{Key: key, Source: "notes-ai", Credits: input.Usage.Credits})
		if errors.Is(err, billing.ErrCreditsExhausted) {
			return ai.ErrAllowanceExceeded
		}
		return err
	}
}
