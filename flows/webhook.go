package flows

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"strings"
)

// WebhookRequest carries parsed JSON and the two headers used for admission.
type WebhookRequest struct {
	Authorization  string
	IdempotencyKey *string
	Body           any
}

// WebhookResult identifies the accepted run and whether it was already queued.
type WebhookResult struct {
	RunID     string `json:"runId"`
	Duplicate bool   `json:"duplicate"`
}

// WebhookRejection is the public trigger error used for webhook refusals.
type WebhookRejection = TriggerError

// webhookDelivery stores hashes of the scoped key and normalized inputs.
type webhookDelivery struct {
	key     [sha256.Size]byte
	payload [sha256.Size]byte
}

// Webhook validates a trigger and admits the run. The application supplies
// its definition catalogue and a lookup for the configured token setting.
func (service *Durable) Webhook(ctx context.Context, flow, trigger string, request WebhookRequest, setting func(string) string) (WebhookResult, error) {
	definition, hook, err := service.findTrigger(ctx, flow, trigger, "trigger.webhook")
	if err != nil {
		return WebhookResult{}, err
	}
	expected := triggerSecret(hook.Config["token"], setting)
	if !matchesWebhookToken(request.Authorization, expected) {
		return WebhookResult{}, &WebhookRejection{401, "Webhook credentials are invalid or the webhook is unavailable."}
	}
	if request.IdempotencyKey != nil && !validDeliveryKey(*request.IdempotencyKey) {
		return WebhookResult{}, &WebhookRejection{400, "Idempotency-Key must be 1 to 128 visible ASCII characters."}
	}
	input, object := asObject(request.Body)
	if !object {
		return WebhookResult{}, &WebhookRejection{400, "Send a JSON object with the flow inputs."}
	}
	normalized, err := validateValues(input, definition.Inputs, "input")
	if err != nil {
		return WebhookResult{}, &WebhookRejection{400, err.Error()}
	}
	if request.IdempotencyKey != nil {
		if _, err := canonicalWebhookValue(map[string]any(normalized), 0); err != nil {
			return WebhookResult{}, err
		}
	}
	graph, err := service.compileExecutable(definition)
	if err != nil {
		return WebhookResult{}, err
	}
	prepared, err := snapshotGraph(graph, normalized)
	if err != nil {
		return WebhookResult{}, err
	}
	var delivery *webhookDelivery
	if request.IdempotencyKey != nil {
		delivery = &webhookDelivery{
			key:     sha256.Sum256([]byte(definition.ID + ":" + trigger + ":" + *request.IdempotencyKey)),
			payload: sha256.Sum256(prepared.inputJSON),
		}
	}
	return service.admit(ctx, prepared, runLineage{}, delivery)
}

// matchesWebhookToken compares fixed-length digests of parsed bearer credentials.
func matchesWebhookToken(header, expected string) bool {
	fields := strings.Fields(header)
	if expected == "" || len(fields) != 2 || strings.TrimSpace(header) != header || !strings.EqualFold(fields[0], "Bearer") {
		return false
	}
	left, right := sha256.Sum256([]byte(fields[1])), sha256.Sum256([]byte(expected))
	return subtle.ConstantTimeCompare(left[:], right[:]) == 1
}

// validDeliveryKey enforces the public visible-ASCII key contract.
func validDeliveryKey(key string) bool {
	if len(key) < 1 || len(key) > 128 {
		return false
	}
	for index := range len(key) {
		if key[index] < '!' || key[index] > '~' {
			return false
		}
	}
	return true
}

// canonicalWebhookValue bounds nesting and normalizes negative zero in the
// detached input. The standard JSON encoder orders object keys for hashing.
func canonicalWebhookValue(value any, depth int) (any, error) {
	if depth > 32 {
		return nil, &WebhookRejection{400, "JSON inputs may be nested at most 32 levels."}
	}
	switch children := value.(type) {
	case map[string]any:
		for name, child := range children {
			normalized, err := canonicalWebhookValue(child, depth+1)
			if err != nil {
				return nil, err
			}
			children[name] = normalized
		}
	case []any:
		for index, child := range children {
			normalized, err := canonicalWebhookValue(child, depth+1)
			if err != nil {
				return nil, err
			}
			children[index] = normalized
		}
	case float64:
		if children == 0 {
			return float64(0), nil
		}
	}
	return value, nil
}

// reserve holds the unique delivery row for the caller's admission transaction.
// Both the receipt and its run commit together, so other callers see a valid ID.
func (delivery webhookDelivery) reserve(ctx context.Context, tx *sql.Tx, proposedID string) (WebhookResult, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO db3_go_flow_webhook_deliveries (delivery_key,payload_hash,run_id)
		VALUES(?,?,?) ON DUPLICATE KEY UPDATE delivery_key=delivery_key`, delivery.key[:], delivery.payload[:], proposedID); err != nil {
		return WebhookResult{}, err
	}
	var hash []byte
	var id string
	if err := tx.QueryRowContext(ctx, `SELECT payload_hash,run_id FROM db3_go_flow_webhook_deliveries WHERE delivery_key=? FOR UPDATE`,
		delivery.key[:]).Scan(&hash, &id); err != nil {
		return WebhookResult{}, err
	}
	if subtle.ConstantTimeCompare(hash, delivery.payload[:]) != 1 {
		return WebhookResult{}, &WebhookRejection{409, "This Idempotency-Key was already used with different inputs."}
	}
	return WebhookResult{RunID: id, Duplicate: id != proposedID}, nil
}
