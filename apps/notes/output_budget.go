package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

const maxOutputBudget = 1_000_000_000
const defaultRequestOutput = 400
const maxProviderWindow = 120 * time.Second

// ErrOutputBudgetDenied marks a definitive application refusal before provider dispatch.
var ErrOutputBudgetDenied = errors.New(ai.ProviderBudgetDeniedMessage)

// outputBudgetSchema owns the durable Notes hold ledger regardless of the host's current allowance setting.
var outputBudgetSchema = migrations.MustDefine("apps/notes/output-budget", []migrations.Migration{{
	ID: "20261212000300_provider_holds", Phase: migrations.Expand, Up: []string{
		`CREATE TABLE IF NOT EXISTS notes_ai_output_holds (
			id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL PRIMARY KEY,
			note_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			owner_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			provider VARCHAR(32) NOT NULL,
			model VARCHAR(255) NOT NULL,
			request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			root_request_id CHAR(26) CHARACTER SET ascii COLLATE ascii_bin NULL,
			state VARCHAR(16) NOT NULL,
			held_tokens INTEGER UNSIGNED NOT NULL,
			reported_tokens INTEGER UNSIGNED NULL,
			provider_status INTEGER UNSIGNED NULL,
			created_at DATETIME(3) NOT NULL,
			settled_at DATETIME(3) NULL,
			INDEX (note_id)
		) ENGINE=InnoDB`,
	},
}, {
	ID: "20261212000400_provider_hold_window", Phase: migrations.Expand, Up: []string{
		`ALTER TABLE notes_ai_output_holds ADD COLUMN reconcile_after_ms BIGINT UNSIGNED NULL`,
	},
}}, migrations.RequireTable("notes_ai_output_holds", "id note_id owner_id provider model request_id root_request_id state held_tokens reported_tokens provider_status created_at settled_at reconcile_after_ms"))

// OutputBudget reserves a per-note lifetime allowance through the app's existing database.
type OutputBudget struct {
	pool          *sql.DB
	limit         uint64
	requestWindow time.Duration
}

// NewOutputBudget configures a Notes allowance with the default provider timeout.
func NewOutputBudget(pool *sql.DB, limit uint64) (*OutputBudget, error) {
	return NewOutputBudgetWithTimeout(pool, limit, maxProviderWindow)
}

// NewOutputBudgetWithTimeout validates the allowance and the configured provider window.
func NewOutputBudgetWithTimeout(pool *sql.DB, limit uint64, requestWindow time.Duration) (*OutputBudget, error) {
	if pool == nil || limit == 0 || limit > maxOutputBudget {
		return nil, errors.New("DB3_NOTES_AI_OUTPUT_BUDGET must be an integer from 1 to 1000000000")
	}
	if requestWindow < time.Second || requestWindow > maxProviderWindow {
		return nil, errors.New("DB3_NOTES_AI_PROVIDER_TIMEOUT_SECONDS must be an integer from 1 to 120")
	}
	return &OutputBudget{pool: pool, limit: limit, requestWindow: requestWindow}, nil
}

// Reserve takes an independent hold for every text request on an authorized saved note.
func (budget *OutputBudget) Reserve(ctx context.Context, input ai.ProviderBudgetInput) (*ai.ProviderBudgetReservation, error) {
	if !db.ValidID(input.Scope) || !strings.HasSuffix(input.Endpoint, "/responses") && !strings.HasSuffix(input.Endpoint, "/chat/completions") {
		return nil, nil
	}
	if !db.ValidID(input.User) {
		return nil, ErrOutputBudgetDenied
	}
	var request map[string]json.RawMessage
	if err := json.Unmarshal(input.Request, &request); err != nil || request == nil {
		return nil, errors.New("invalid Notes provider request")
	}
	field := "max_output_tokens"
	if strings.HasSuffix(input.Endpoint, "/chat/completions") {
		field = "max_completion_tokens"
		if _, current := request[field]; !current {
			if _, legacy := request["max_tokens"]; legacy {
				field = "max_tokens"
			}
		}
	}
	requested := uint64(defaultRequestOutput)
	if count := budgetTokenCount(request[field]); count != nil && *count > 0 {
		requested = uint64(*count)
	}
	root := budgetID(input.RootRequestID)
	if root == "" {
		root = budgetID(input.RequestID)
	}
	deadline := time.Now().Add(budget.requestWindow)

	// The note lock fences concurrent allowance claims and a redelivered turn with unresolved provider work.
	tx, err := budget.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var owner string
	err = tx.QueryRowContext(ctx, "SELECT owner_id FROM db3_go_notes WHERE id=? FOR UPDATE", input.Scope).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) || err == nil && owner != input.User {
		return nil, ErrOutputBudgetDenied
	}
	if err != nil {
		return nil, err
	}
	var used, blocked, databaseNow uint64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(CASE WHEN state IN ('settled','released','recovered')
		THEN COALESCE(reported_tokens,0) ELSE GREATEST(held_tokens,COALESCE(reported_tokens,0)) END),0),
		COALESCE(MAX(CASE WHEN root_request_id=NULLIF(?,'') AND state IN ('pending','recovered') THEN 1 ELSE 0 END),0),
		CEIL(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))*1000)
		FROM notes_ai_output_holds WHERE note_id=?`, root, input.Scope).Scan(&used, &blocked, &databaseNow); err != nil {
		return nil, err
	}
	if used >= budget.limit || blocked != 0 {
		return nil, ErrOutputBudgetDenied
	}
	held := min(requested, budget.limit-used)
	request[field], _ = json.Marshal(held)
	replacement, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	id, err := db.NewID()
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO notes_ai_output_holds
		(id,note_id,owner_id,provider,model,request_id,root_request_id,state,held_tokens,reconcile_after_ms,created_at)
		VALUES (?,?,?,?,?,NULLIF(?,''),NULLIF(?,''),'pending',?,?,UTC_TIMESTAMP(3))`,
		id, input.Scope, input.User, input.Provider, input.Model, budgetID(input.RequestID), root, held,
		databaseNow+uint64(budget.requestWindow.Milliseconds())); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &ai.ProviderBudgetReservation{
		Request:  replacement,
		Deadline: deadline,
		Settle: func(cleanup context.Context, result ai.ProviderBudgetResult) error {
			return budget.settle(cleanup, id, input.Scope, result)
		},
	}, nil
}

// settle records evidence once and retains the held allowance whenever the measured result is incomplete.
func (budget *OutputBudget) settle(ctx context.Context, id, note string, result ai.ProviderBudgetResult) error {
	var payload struct {
		Usage struct {
			Output     json.RawMessage `json:"output_tokens"`
			Completion json.RawMessage `json:"completion_tokens"`
		}
	}
	if err := json.Unmarshal(result.Payload, &payload); err != nil {
		result.Uncertain = true
	}
	reported := budgetTokenCount(payload.Usage.Output)
	if len(payload.Usage.Output) == 0 || string(payload.Usage.Output) == "null" {
		reported = budgetTokenCount(payload.Usage.Completion)
	}
	state := "uncertain"
	if result.BeforeDispatch {
		state = "released"
		reported = new(uint32)
	} else if !result.Uncertain && reported != nil {
		state = "settled"
	}
	// Even usage above the provider cap must become visible before another admission for this note.
	tx, err := budget.pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockBudgetNote(ctx, tx, note); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE notes_ai_output_holds SET state=?,reported_tokens=?,provider_status=?,settled_at=UTC_TIMESTAMP(3)
		WHERE id=? AND state='pending'`, state, reported, result.Status, id); err != nil {
		return err
	}
	return tx.Commit()
}

// ReconcileOutputHold adopts verified provider usage for an uncertain or expired pending hold.
// A recovered pending hold fences future model dispatch for the same logical request.
func ReconcileOutputHold(ctx context.Context, pool *sql.DB, id string, output uint32) error {
	return recordOutputHold(ctx, pool, id, output, false)
}

// RecoverLegacyOutputHold applies verified usage after the old caller has stopped processing the hold.
// It only recovers pending rows created without a recovery deadline.
func RecoverLegacyOutputHold(ctx context.Context, pool *sql.DB, id string, output uint32) error {
	return recordOutputHold(ctx, pool, id, output, true)
}

// recordOutputHold writes one terminal count and accepts an identical repeat under the admission lock.
func recordOutputHold(ctx context.Context, pool *sql.DB, id string, output uint32, legacy bool) error {
	if !db.ValidID(id) {
		return errors.New("supply a hold ULID and a confirmed unsigned output token count")
	}
	var note string
	if err := pool.QueryRowContext(ctx, "SELECT note_id FROM notes_ai_output_holds WHERE id=?", id).Scan(&note); err != nil {
		return errors.New("provider hold is unavailable")
	}
	eligible := "(state='uncertain' OR (state='pending' AND reconcile_after_ms <= UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))*1000))"
	recorded := "state IN ('settled','recovered')"
	refusal := "only uncertain or expired pending provider holds can be reconciled"
	if legacy {
		eligible = "state='pending' AND reconcile_after_ms IS NULL"
		recorded = "state='recovered' AND reconcile_after_ms IS NULL"
		refusal = "only pending provider holds without a recorded deadline can be recovered"
	}
	// Admission and reconciliation must agree on how many tokens the note has available.
	tx, err := pool.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockBudgetNote(ctx, tx, note); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE notes_ai_output_holds SET state=IF(state='pending','recovered','settled'),
		reported_tokens=?,settled_at=UTC_TIMESTAMP(3)
		WHERE id=? AND `+eligible, output, id)
	if err != nil {
		return err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if updated == 0 {
		var recordedID string
		err := tx.QueryRowContext(ctx, `SELECT id FROM notes_ai_output_holds
			WHERE id=? AND reported_tokens=? AND `+recorded+` FOR UPDATE`, id, output).Scan(&recordedID)
		if errors.Is(err, sql.ErrNoRows) {
			return errors.New(refusal)
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// lockBudgetNote serializes changes to a hold against admission even if ownership changed.
// A deleted note can no longer admit work, but its outstanding hold still needs settlement.
func lockBudgetNote(ctx context.Context, tx *sql.Tx, note string) error {
	var id string
	err := tx.QueryRowContext(ctx, "SELECT id FROM db3_go_notes WHERE id=? FOR UPDATE", note).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

// budgetTokenCount accepts a portable unsigned token observation, including a confirmed zero.
func budgetTokenCount(raw json.RawMessage) *uint32 {
	var value *uint32
	if json.Unmarshal(raw, &value) != nil {
		return nil
	}
	return value
}

// budgetID retains durable request correlation when it is available and canonical.
func budgetID(value string) string {
	if db.ValidID(value) {
		return value
	}
	return ""
}
