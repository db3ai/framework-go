package flows

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
)

const maxFormBody = 64 << 10

// FormHandler serves GET and POST requests with flow and trigger path parameters.
// Mount it at WebhookPrefix + "/{flow}/{trigger}/form".
func (service *Durable) FormHandler(options FormOptions) http.HandlerFunc {
	return func(w http.ResponseWriter, request *http.Request) {
		var page FormResponse
		var err error
		flow, trigger, action := request.PathValue("flow"), request.PathValue("trigger"), request.URL.EscapedPath()
		switch request.Method {
		case http.MethodGet, http.MethodHead:
			page, err = service.FormPage(request.Context(), flow, trigger, action, options)
		case http.MethodPost:
			var fields map[string]string
			fields, err = readFormFields(w, request)
			if err == nil {
				page, err = service.SubmitForm(request.Context(), flow, trigger, FormSubmission{
					Action: action, Fields: fields, RemoteIP: formPeer(request.RemoteAddr),
				}, options)
			}
		default:
			w.Header().Set("Allow", "GET, HEAD, POST")
			writeTriggerJSON(w, 405, Values{"error": "Use GET or POST for a hosted form."})
			return
		}
		var refusal *TriggerError
		switch {
		case errors.As(err, &refusal):
			writeTriggerJSON(w, refusal.Status, Values{"error": refusal.Message})
		case err != nil:
			writeTriggerJSON(w, 500, Values{"error": "The flow could not be started."})
		default:
			for name, value := range page.Headers {
				w.Header().Set(name, value)
			}
			w.Header().Del("X-Frame-Options")
			w.WriteHeader(page.Status)
			if request.Method != http.MethodHead {
				_, _ = io.WriteString(w, page.HTML)
			}
		}
	}
}

// readFormFields decodes the supported submission formats and bounds body size.
func readFormFields(w http.ResponseWriter, request *http.Request) (map[string]string, error) {
	header := request.Header.Get("Content-Type")
	if header == "" && request.ContentLength == 0 {
		return nil, nil
	}
	mediaType, _, err := mime.ParseMediaType(header)
	if err != nil || (mediaType != "application/x-www-form-urlencoded" && mediaType != "application/json" && mediaType != "text/plain") {
		return nil, &TriggerError{415, "Send form-encoded data or JSON."}
	}
	limit := int64(maxFormBody)
	if mediaType != "application/x-www-form-urlencoded" {
		limit = maxPayloadBytes
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, request.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return nil, &TriggerError{413, "The body exceeds the form size limit."}
		}
		return nil, &TriggerError{400, "The body could not be read."}
	}
	values := map[string]string{}
	switch mediaType {
	case "application/x-www-form-urlencoded":
		// In URL form data, a literal semicolon belongs to the field value.
		query, err := url.ParseQuery(strings.ReplaceAll(string(body), ";", "%3B"))
		if err != nil {
			return nil, &TriggerError{400, "Send valid form-encoded data."}
		}
		for key, items := range query {
			values[key] = items[len(items)-1]
		}
	case "application/json":
		var decoded any
		if err := json.Unmarshal(body, &decoded); err != nil {
			return nil, &TriggerError{400, "Send a valid JSON body."}
		}
		if object, ok := asObject(decoded); ok {
			for key, value := range object {
				values[key] = javascriptText(value)
			}
		}
	}
	return values, nil
}

// formPeer reads the transport's direct address without trusting client headers.
func formPeer(address string) netip.Addr {
	if peer, err := netip.ParseAddrPort(address); err == nil {
		return peer.Addr()
	}
	peer, _ := netip.ParseAddr(address)
	return peer
}
