package flows

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"

	"github.com/db3ai/framework-go/server"
)

// WebhookPrefix is the shared root for application workflow triggers.
const WebhookPrefix = "/_db3/flows"

// WebhookHandler serves POST requests with flow and trigger path parameters.
// The application can mount it at WebhookPrefix + "/{flow}/{trigger}".
func (service *Durable) WebhookHandler(setting func(string) string) http.HandlerFunc {
	return func(w http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeTriggerJSON(w, http.StatusMethodNotAllowed, Values{"error": "Use POST for a webhook delivery."})
			return
		}
		body, rejection := readWebhookBody(w, request)
		if rejection != nil {
			writeTriggerJSON(w, rejection.Status, Values{"error": rejection.Message})
			return
		}
		var key *string
		if keys := request.Header.Values("Idempotency-Key"); len(keys) > 0 {
			key = &keys[0]
		}
		result, err := service.Webhook(request.Context(), request.PathValue("flow"), request.PathValue("trigger"),
			WebhookRequest{Authorization: request.Header.Get("Authorization"), IdempotencyKey: key, Body: body}, setting)
		switch {
		case errors.As(err, &rejection):
			writeTriggerJSON(w, rejection.Status, Values{"error": rejection.Message})
		case err != nil:
			writeTriggerJSON(w, http.StatusInternalServerError, Values{"error": "The flow could not be started."})
		default:
			writeTriggerJSON(w, http.StatusAccepted, Values{"runId": result.RunID, "status": "accepted", "duplicate": result.Duplicate})
		}
	}
}

// readWebhookBody checks the content type and bounds the complete HTTP body.
func readWebhookBody(w http.ResponseWriter, request *http.Request) (any, *WebhookRejection) {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || (mediaType != "application/json" && mediaType != "text/plain") {
		return nil, &WebhookRejection{http.StatusUnsupportedMediaType, "Send an application/json request body."}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, request.Body, maxPayloadBytes))
	if err != nil {
		var large *http.MaxBytesError
		if errors.As(err, &large) {
			return nil, &WebhookRejection{http.StatusRequestEntityTooLarge, "The body exceeds the webhook size limit."}
		}
		return nil, &WebhookRejection{http.StatusBadRequest, "The body could not be read."}
	}
	if mediaType == "text/plain" {
		return string(body), nil
	}
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		return nil, &WebhookRejection{http.StatusBadRequest, "Send a valid JSON body."}
	}
	return value, nil
}

// writeTriggerJSON writes the bounded result or a safe client error.
func writeTriggerJSON(w http.ResponseWriter, status int, data Values) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if err := server.WriteJSON(w, status, data); err != nil {
		server.RecordHTTPError(w, err)
	}
}
