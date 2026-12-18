package ai

import (
	"context"
	"database/sql"
	"errors"
)

// ToolExecution exposes the tracked run and provider's call ID to tool handlers.
// ConversationID and RunID are empty for untracked Agent.Run calls. CallID is
// scoped to the run and never supplies application authorization.
type ToolExecution struct {
	ConversationID string
	RunID          string
	CallID         string
}

type toolExecutionKey struct{}

// CurrentToolExecution reads the execution identity from an active tool callback.
func CurrentToolExecution(ctx context.Context) ToolExecution {
	execution, _ := ctx.Value(toolExecutionKey{}).(ToolExecution)
	return execution
}

// trackToolRun sets the durable root before any of its registered tools are called.
func trackToolRun(ctx context.Context, turn conversationTurn) context.Context {
	return context.WithValue(ctx, toolExecutionKey{}, ToolExecution{ConversationID: turn.conversationID, RunID: turn.requestID})
}

// toolRequestParent derives lineage from the admitted tool, never model input. A paid tool must
// retain tracked attribution to the same actor and scope for its calls to use the parent's hold.
func toolRequestParent(ctx context.Context, requested, user, scope string, untracked bool) (string, error) {
	execution := CurrentToolExecution(ctx)
	if budget, _ := ctx.Value(agentCreditBudgetKey{}).(*agentCreditBudget); budget != nil {
		if untracked {
			return "", errors.New("a paid AI tool call requires tracked provider work")
		}
		if execution.CallID == "" || execution.RunID == "" || budget.scope.User != user || budget.scope.Scope != scope {
			return "", ErrConversationUnavailable
		}
	}
	if execution.CallID == "" || execution.RunID == "" || untracked {
		return requested, nil
	}
	if requested != "" && requested != execution.RunID {
		return "", ErrConversationUnavailable
	}
	return execution.RunID, nil
}

// requestOwnerReader accepts the pool or a transaction during child admission.
type requestOwnerReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// requireRequestOwner proves that the persisted parent belongs to the same actor and scope.
func requireRequestOwner(ctx context.Context, reader requestOwnerReader, parent, user, scope string) error {
	var id string
	err := reader.QueryRowContext(ctx, `SELECT r.id FROM db3_go_ai_requests r
		LEFT JOIN db3_go_ai_conversations c ON c.id=r.conversation_id
		WHERE r.id=? AND COALESCE(r.direct_user,c.user_id)=? AND COALESCE(r.direct_scope,c.scope_id)=?`,
		parent, user, scope).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrConversationUnavailable
	}
	return err
}
