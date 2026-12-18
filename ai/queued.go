package ai

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/queue"
)

const queuedAgentJob = "db3.ai.turn"
const queuedAgentJobVersion = 1

// QueuedTurnJob returns the durable job contract used for queued agent turns.
func QueuedTurnJob() queue.JobType {
	return queue.JobType{Name: queuedAgentJob, Version: queuedAgentJobVersion}
}

// ErrSubmissionConflict means one admission key was reused for different input.
var ErrSubmissionConflict = errors.New("submission key was already used with different input")

// ResolveQueuedAgent constructs the current, authorized agent for an admitted
// actor and scope. The job contains the saved request ID and no executable code.
type ResolveQueuedAgent func(context.Context, ConversationScope) (Agent, error)

// QueuedAgentOptions selects the worker queue and its attempt policy.
type QueuedAgentOptions struct {
	Queue       string
	LeaseFor    time.Duration
	RetryAfter  time.Duration
	MaxAttempts int
	// Settle runs after the provider result is durable. Writes must be idempotent by RequestID.
	Settle func(context.Context, QueuedSettlement) error
	// Credits selects optional prepaid admission and usage accounting.
	Credits *QueuedCredits
	// Registry contains the registered constructors and model identities for serialized runs.
	Registry *QueuedAgentRegistry
}

// QueuedSettlement contains the saved result and scoped provider measurements for an application charge.
type QueuedSettlement struct {
	QueuedTurnReceipt
	Scope  ConversationScope
	Result Result
	Usage  RunUsage
}

// QueuedTurnReceipt acknowledges the committed request and queue job.
type QueuedTurnReceipt struct {
	ConversationID string `json:"conversationId"`
	RequestID      string `json:"requestId"`
	JobID          string `json:"jobId"`
}

// QueuedTurn is the owner-authorized status of an accepted turn.
type QueuedTurn struct {
	QueuedTurnReceipt
	Status         string          `json:"status"`
	Text           *string         `json:"text"`
	Error          *RunFailure     `json:"error,omitempty"`
	OutputMetadata json.RawMessage `json:"outputMetadata,omitempty"`
}

// QueuedAgents runs registered agents through the host's durable queue.
type QueuedAgents struct {
	store   *ConversationStore
	options QueuedAgentOptions
	agents  map[string]ResolveQueuedAgent
	wake    <-chan struct{}
}

type queuedJobBinding struct {
	queue string
	jobID string
}

type queuedDelivery struct {
	RequestID string `json:"requestId"`
}

// NewQueuedAgents freezes the application catalogue and binds one worker queue.
func NewQueuedAgents(store *ConversationStore, options QueuedAgentOptions, agents map[string]ResolveQueuedAgent) (*QueuedAgents, error) {
	if store == nil || (len(agents) == 0 && options.Registry == nil) {
		return nil, errors.New("queued AI requires a store and registered agents")
	}
	if options.Queue == "" {
		options.Queue = "ai"
	}
	if options.LeaseFor == 0 {
		options.LeaseFor = conversationTimeout
	}
	if options.MaxAttempts == 0 {
		options.MaxAttempts = 3
	}
	if options.LeaseFor < time.Second || options.LeaseFor > time.Hour ||
		options.MaxAttempts < 1 || options.MaxAttempts > 100 ||
		options.RetryAfter < 0 || options.RetryAfter > 7*24*time.Hour {
		return nil, errors.New("invalid queued AI retry or lease policy")
	}
	if options.Credits != nil {
		policy := *options.Credits
		if policy.Credits == nil || policy.Wallet == nil {
			return nil, errors.New("queued AI credits require a credit service and wallet selector")
		}
		options.Credits = &policy
	}
	registry := make(map[string]ResolveQueuedAgent, len(agents))
	for name, resolve := range agents {
		if resolve == nil || (ConversationScope{Agent: name}).validate() != nil {
			return nil, errors.New("invalid queued agent registration")
		}
		registry[name] = resolve
	}
	return &QueuedAgents{store: store, options: options, agents: registry, wake: store.wakeFor(options.Queue)}, nil
}

// Migrate installs both the conversation schema and inherited queue schema.
func (service *QueuedAgents) Migrate(ctx context.Context) error {
	_, err := migrations.Apply(ctx, service.store.pool, migrations.Policy{}, queue.Migrations(), Migrations())
	return err
}

// Submit accepts one intentional send. Its prompt, receipt and queue identity
// commit atomically. Repeating a submission key returns the original receipt.
func (service *QueuedAgents) Submit(ctx context.Context, scope ConversationScope, conversationID, prompt, key string) (QueuedTurnReceipt, error) {
	return service.SubmitWithFiles(ctx, scope, conversationID, prompt, key, nil)
}

// SubmitWithFiles durably admits the application-authorized file IDs alongside the prompt.
func (service *QueuedAgents) SubmitWithFiles(ctx context.Context, scope ConversationScope, conversationID, prompt, key string, files []string) (QueuedTurnReceipt, error) {
	return service.submit(ctx, scope, conversationID, prompt, key, files, nil)
}

// SubmitRegistered records a concrete registered agent's state alongside an admitted turn.
func (service *QueuedAgents) SubmitRegistered(ctx context.Context, scope ConversationScope, conversationID, prompt, key string, files []string, agent QueuedAgentState) (QueuedTurnReceipt, error) {
	state, err := service.options.Registry.prepare(scope.Agent, agent)
	if err != nil {
		return QueuedTurnReceipt{}, err
	}
	return service.submit(ctx, scope, conversationID, prompt, key, files, state)
}

// submit writes the immutable constructor state in the same transaction as the receipt.
func (service *QueuedAgents) submit(ctx context.Context, scope ConversationScope, conversationID, prompt, key string, files []string, constructor []byte) (QueuedTurnReceipt, error) {
	if err := scope.validate(); err != nil {
		return QueuedTurnReceipt{}, err
	}
	if !service.acceptsAgent(scope.Agent, constructor) {
		return QueuedTurnReceipt{}, errors.New("queued agent is not registered")
	}
	if !validConversationPrompt(prompt) || (key != "" && (!utf8.ValidString(key) || strings.TrimSpace(key) == "" || len(key) > 128)) {
		return QueuedTurnReceipt{}, errors.New("invalid queued AI input or submission key")
	}
	if err := ValidateUserFiles(files); err != nil {
		return QueuedTurnReceipt{}, err
	}
	// The receipt, saved message and eventual job must refer to one admission.
	transaction, err := service.store.jobs.Begin(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return QueuedTurnReceipt{}, err
	}
	tx := transaction.SQL()
	defer tx.Rollback()
	var admissionKey [sha256.Size]byte
	if key != "" {
		admissionKey = hashSubmission(scope.User, scope.Scope, scope.Agent, key)
		inputs := append([]string{conversationID, prompt}, files...)
		if scope.Metadata != nil {
			encoded, err := json.Marshal(scope.Metadata)
			if err != nil {
				return QueuedTurnReceipt{}, err
			}
			inputs = append(inputs, string(encoded))
		}
		legacy := hashSubmission(inputs...)
		fingerprint := constructorFingerprint(legacy, constructor)
		previous, err := lockSubmission(ctx, tx, admissionKey[:], fingerprint[:], legacy[:])
		if err != nil {
			return QueuedTurnReceipt{}, err
		}
		if previous != nil {
			return *previous, nil
		}
	}
	state, err := lockConversation(ctx, tx, scope, conversationID)
	if err != nil {
		return QueuedTurnReceipt{}, err
	}
	if state.active.Valid {
		name, err := steeringQueue(ctx, tx, state.active.String)
		if err != nil {
			return QueuedTurnReceipt{}, err
		}
		if name != "" && name != service.options.Queue {
			return QueuedTurnReceipt{}, ErrConversationBusy
		}
	}
	if policy := service.options.Credits; policy != nil {
		if err := policy.admit(ctx, tx, scope); err != nil {
			return QueuedTurnReceipt{}, err
		}
	}
	receipt, sequence, err := enqueueTurn(ctx, transaction, state, Message{Role: "user", Text: prompt, Files: files}, service.options, constructor)
	if err != nil {
		return QueuedTurnReceipt{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE db3_go_ai_conversations SET last_sequence=?,updated_at=UTC_TIMESTAMP(6) WHERE id=?`, sequence, state.id); err != nil {
		return QueuedTurnReceipt{}, err
	}
	if key != "" {
		if _, err := tx.ExecContext(ctx, "UPDATE db3_go_ai_submissions SET request_id=? WHERE admission_key=?", receipt.RequestID, admissionKey[:]); err != nil {
			return QueuedTurnReceipt{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return QueuedTurnReceipt{}, err
	}
	service.store.notifyQueue(ctx, service.options.Queue)
	service.store.notifyCommitted(ctx, state.id)
	return receipt, nil
}

// enqueueTurn admits a regular question or late steering under the existing conversation lock.
func enqueueTurn(ctx context.Context, transaction *queue.Transaction, state lockedConversation, prompt Message, options QueuedAgentOptions, constructor []byte) (QueuedTurnReceipt, uint64, error) {
	tx := transaction.SQL()
	tail, err := queuedHead(ctx, tx, state.id, true)
	if err != nil {
		return QueuedTurnReceipt{}, 0, err
	}
	if tail.queue != "" && tail.queue != options.Queue {
		return QueuedTurnReceipt{}, 0, ErrConversationBusy
	}
	requestID, err := db.NewID()
	if err != nil {
		return QueuedTurnReceipt{}, 0, err
	}
	turn := conversationTurn{conversationID: state.id, requestID: requestID}
	sequence, err := writeQuestion(ctx, tx, turn, state.sequence, prompt, "queued")
	if err != nil {
		return QueuedTurnReceipt{}, 0, err
	}
	payload, err := json.Marshal(queuedDelivery{RequestID: requestID})
	if err != nil {
		return QueuedTurnReceipt{}, 0, err
	}
	var delay time.Duration
	if tail.jobID == "" {
		delay = max(0, state.remaining)
	}
	jobID, err := transaction.Dispatch(ctx, options.Queue, queuedAgentJob, queuedAgentJobVersion, payload, queue.Options{
		Delay: delay, MaxAttempts: options.MaxAttempts,
		PredecessorID: tail.jobID, IdempotencyKey: "ai:" + requestID,
	})
	if err != nil {
		return QueuedTurnReceipt{}, 0, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_ai_queued_runs(request_id,conversation_id,input_sequence,queue_name,job_id,constructor_state)
		VALUES(?,?,?,?,?,?)`, requestID, state.id, sequence, options.Queue, jobID, constructor); err != nil {
		return QueuedTurnReceipt{}, 0, err
	}
	return QueuedTurnReceipt{ConversationID: state.id, RequestID: requestID, JobID: jobID}, sequence, nil
}

// ReadRun reads an accepted turn only when actor, scope, agent and conversation agree.
func (service *QueuedAgents) ReadRun(ctx context.Context, scope ConversationScope, conversationID, requestID string) (QueuedTurn, error) {
	if err := scope.validate(); err != nil {
		return QueuedTurn{}, err
	}
	if !db.ValidID(conversationID) || !db.ValidID(requestID) {
		return QueuedTurn{}, ErrConversationUnavailable
	}
	var run QueuedTurn
	var text, failureCode sql.NullString
	var metadata []byte
	err := service.store.pool.QueryRowContext(ctx, `SELECT q.conversation_id,q.request_id,q.job_id,r.status,q.result_text,r.error_code,r.output_metadata
		FROM db3_go_ai_queued_runs q JOIN db3_go_ai_requests r ON r.id=q.request_id
		JOIN db3_go_ai_conversations c ON c.id=q.conversation_id
		WHERE q.request_id=? AND q.queue_name=? AND c.id=? AND c.user_id=? AND c.scope_id=? AND c.agent=?`,
		requestID, service.options.Queue, conversationID, scope.User, scope.Scope, scope.Agent).
		Scan(&run.ConversationID, &run.RequestID, &run.JobID, &run.Status, &text, &failureCode, &metadata)
	if errors.Is(err, sql.ErrNoRows) {
		return QueuedTurn{}, ErrConversationUnavailable
	}
	if text.Valid {
		run.Text = &text.String
	}
	if run.Status == "completed" {
		run.OutputMetadata = metadata
	}
	if run.Status == "failed" && failureCode.String == InvalidAgentOutputCode {
		run.Error = &RunFailure{Code: InvalidAgentOutputCode, Message: ErrAgentOutputRejected.Error()}
	}
	if run.Status == "failed" && failureCode.String == ContextLimitExceededCode {
		code, message := streamError(ErrContextLimitExceeded)
		run.Error = &RunFailure{Code: code, Message: message}
	}
	if run.Status == "failed" && failureCode.String == ProviderBudgetDeniedCode {
		run.Error = &RunFailure{Code: ProviderBudgetDeniedCode, Message: ProviderBudgetDeniedMessage}
	}
	if run.Status == "failed" && failureCode.String == ProviderInactivityCode {
		run.Error = &RunFailure{Code: ProviderInactivityCode, Message: ProviderInactivityMessage}
	}
	if run.Status == "failed" && (failureCode.String == RunCreditsExhaustedCode || failureCode.String == RunCreditLimitCode) {
		run.Error = &RunFailure{Code: failureCode.String, Message: creditRefusalMessage(failureCode.String)}
	}
	return run, err
}

// queuedHead reads the earliest or latest unfinished binding under the caller's conversation lock.
func queuedHead(ctx context.Context, tx *sql.Tx, id string, latest bool) (queuedJobBinding, error) {
	order := "ASC"
	if latest {
		order = "DESC"
	}
	var head queuedJobBinding
	err := tx.QueryRowContext(ctx, `SELECT q.queue_name,q.job_id FROM db3_go_ai_queued_runs q
		JOIN db3_go_ai_requests r ON r.id=q.request_id
		WHERE q.conversation_id=? AND r.status IN ('queued','running')
		ORDER BY q.input_sequence `+order+" LIMIT 1", id).Scan(&head.queue, &head.jobID)
	if errors.Is(err, sql.ErrNoRows) {
		return queuedJobBinding{}, nil
	}
	return head, err
}

// lockSubmission serializes all uses of a key and preserves matching receipts admitted before constructor state.
func lockSubmission(ctx context.Context, tx *sql.Tx, key, fingerprint, legacy []byte) (*QueuedTurnReceipt, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_ai_submissions(admission_key,fingerprint)
		VALUES(?,?) ON DUPLICATE KEY UPDATE admission_key=admission_key`, key, fingerprint); err != nil {
		return nil, err
	}
	var saved []byte
	var request sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT fingerprint, request_id FROM db3_go_ai_submissions
		WHERE admission_key=? FOR UPDATE`, key).Scan(&saved, &request); err != nil {
		return nil, err
	}
	matches := bytes.Equal(saved, fingerprint)
	if !matches && (!request.Valid || !bytes.Equal(saved, legacy)) {
		return nil, ErrSubmissionConflict
	}
	if !request.Valid {
		return nil, nil
	}
	var receipt QueuedTurnReceipt
	var hasState bool
	err := tx.QueryRowContext(ctx, "SELECT conversation_id,request_id,job_id,constructor_state IS NOT NULL FROM db3_go_ai_queued_runs WHERE request_id=?", request.String).
		Scan(&receipt.ConversationID, &receipt.RequestID, &receipt.JobID, &hasState)
	if err == nil && !matches && hasState {
		return nil, ErrSubmissionConflict
	}
	return &receipt, err
}

// acceptsAgent selects the registration corresponding to a saved or legacy input.
func (service *QueuedAgents) acceptsAgent(name string, constructor []byte) bool {
	if constructor != nil {
		return service.options.Registry.registered(name)
	}
	return service.agents[name] != nil
}

// constructorFingerprint binds an admitted state to its idempotency key without changing legacy keys.
func constructorFingerprint(legacy [sha256.Size]byte, constructor []byte) [sha256.Size]byte {
	if constructor == nil {
		return legacy
	}
	return hashSubmission("serialized-agent-v1", fmt.Sprintf("%x", legacy), string(constructor))
}

// hashSubmission binds variable-length identity components without ambiguities.
func hashSubmission(parts ...string) [sha256.Size]byte {
	encoded, _ := json.Marshal(parts)
	return sha256.Sum256(encoded)
}

// wakeFor provides a coalescing local notification scoped to an exact named queue.
func (store *ConversationStore) wakeFor(name string) chan struct{} {
	store.wakeMu.Lock()
	defer store.wakeMu.Unlock()
	channel := store.wake[name]
	if channel == nil {
		channel = make(chan struct{}, 1)
		store.wake[name] = channel
	}
	return channel
}

// Wake schedules another claim in this local worker after a trusted work notification.
// The database still decides which delivery, if any, can be claimed.
func (service *QueuedAgents) Wake() {
	service.store.wakeQueue(service.options.Queue)
}

// wakeQueue coalesces notifications while the local worker is busy or starting.
func (store *ConversationStore) wakeQueue(name string) {
	select {
	case store.wakeFor(name) <- struct{}{}:
	default:
	}
}

// notifyQueue wakes local and optional remote workers after their queue change commits.
func (store *ConversationStore) notifyQueue(ctx context.Context, name string) {
	store.wakeQueue(name)
	if signals := store.signals.Load(); signals != nil && signals.QueueReady != nil {
		defer func() { _ = recover() }()
		signals.QueueReady(context.WithoutCancel(ctx), name)
	}
}

// checkQueuedDelivery refuses unknown job contracts or malformed request IDs.
func checkQueuedDelivery(job queue.Lease) (queuedDelivery, error) {
	var delivery queuedDelivery
	if job.Name != queuedAgentJob || job.Version != queuedAgentJobVersion || json.Unmarshal(job.Payload, &delivery) != nil || !db.ValidID(delivery.RequestID) {
		return queuedDelivery{}, fmt.Errorf("invalid AI queue delivery %q", job.ID)
	}
	return delivery, nil
}
