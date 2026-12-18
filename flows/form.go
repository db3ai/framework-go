package flows

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// FormOptions supplies application settings and the optional challenge adapter.
type FormOptions struct {
	Setting         func(string) string
	VerifyTurnstile TurnstileVerifier
}

// FormSubmission holds decoded form fields and the transport's peer address.
type FormSubmission struct {
	Action   string
	Fields   map[string]string
	RemoteIP netip.Addr
}

// FormResponse contains one standalone page and its embedding policy.
type FormResponse struct {
	Status  int
	Headers map[string]string
	HTML    string
}

// formSettings describes the rendered form for one declared trigger.
type formSettings struct {
	title   string
	intro   string
	submit  string
	thanks  string
	siteKey string
	fields  []string
	headers map[string]string
}

// FormPage renders the public fields for a declared hosted form.
func (service *Durable) FormPage(ctx context.Context, flow, trigger, action string, options FormOptions) (FormResponse, error) {
	definition, authored, err := service.findTrigger(ctx, flow, trigger, "trigger.form")
	if err != nil {
		return FormResponse{}, err
	}
	settings, err := readFormSettings(definition, authored, options.Setting)
	if err != nil {
		return FormResponse{}, err
	}
	return renderForm(definition, settings, FormSubmission{Action: action}, "")
}

// SubmitForm verifies the challenge and inputs before admitting a durable run.
// A honeypot submission receives the confirmation without admitting work.
func (service *Durable) SubmitForm(ctx context.Context, flow, trigger string, request FormSubmission, options FormOptions) (FormResponse, error) {
	definition, authored, err := service.findTrigger(ctx, flow, trigger, "trigger.form")
	if err != nil {
		return FormResponse{}, err
	}
	settings, err := readFormSettings(definition, authored, options.Setting)
	if err != nil {
		return FormResponse{}, err
	}
	if request.Fields["_website"] != "" {
		return renderFormDone(settings)
	}
	if settings.siteKey != "" {
		secret := triggerSecret(authored.Config["turnstileSecret"], options.Setting)
		if secret == "" {
			return FormResponse{}, &TriggerError{503, "This form is not set up yet."}
		}
		verify := options.VerifyTurnstile
		if verify == nil {
			verify = verifyTurnstile
		}
		token := request.Fields["cf-turnstile-response"]
		if token == "" || len(token) > maxTurnstileTokenBytes ||
			!verify(ctx, TurnstileVerification{Secret: secret, Response: token, RemoteIP: request.RemoteIP}) {
			return renderForm(definition, settings, request, "Please complete the check and send again.")
		}
	}
	values, err := validateValues(formValues(definition.Inputs, request.Fields), definition.Inputs, "input")
	if err != nil {
		return renderForm(definition, settings, request, friendlyFormError(err))
	}
	graph, err := service.compileExecutable(definition)
	if err != nil {
		return FormResponse{}, err
	}
	prepared, err := snapshotGraph(graph, values)
	if err != nil {
		return FormResponse{}, err
	}
	if _, err := service.admit(ctx, prepared, runLineage{}, nil); err != nil {
		return FormResponse{}, err
	}
	return renderFormDone(settings)
}

// readFormSettings resolves display values independently from submitted input.
func readFormSettings(definition Definition, trigger Trigger, setting func(string) string) (formSettings, error) {
	scope := referenceScope{setting: setting}
	config := trigger.Config
	var settings formSettings
	for _, field := range []struct {
		name string
		into *string
	}{
		{"title", &settings.title}, {"intro", &settings.intro}, {"submit", &settings.submit},
		{"thanks", &settings.thanks}, {"turnstileSiteKey", &settings.siteKey},
	} {
		value, err := scope.resolve(config[field.name], false)
		if err != nil {
			return formSettings{}, err
		}
		*field.into, _ = value.(string)
	}
	if _, guarded := config["turnstileSiteKey"]; guarded && settings.siteKey == "" {
		return formSettings{}, &TriggerError{503, "This form is not set up yet."}
	}
	if items, ordered := config["fields"].([]any); ordered {
		settings.fields = make([]string, 0, len(items))
		for _, item := range items {
			name := javascriptText(item)
			if _, exists := definition.Inputs[name]; exists {
				settings.fields = append(settings.fields, name)
			}
		}
	} else {
		for name := range definition.Inputs {
			settings.fields = append(settings.fields, name)
		}
		slices.Sort(settings.fields)
	}
	settings.headers = formHeaders(config["embedOn"])
	return settings, nil
}

// formValues converts the browser's named fields to the declared input types.
func formValues(fields Fields, submitted map[string]string) Values {
	values := Values{}
	for name, definition := range fields {
		raw := submitted[name]
		switch {
		case definition.Type == "boolean":
			values[name] = raw == "on" || raw == "true"
		case raw == "":
		case definition.Type == "number":
			values[name] = asNumber(raw)
		default:
			values[name] = raw
		}
	}
	return values
}

// friendlyFormError replaces the schema path prefix with a readable field name.
func friendlyFormError(err error) string {
	message := strings.ReplaceAll(err.Error(), "input.", "")
	first, size := utf8.DecodeRuneInString(message)
	return string(unicode.ToUpper(first)) + message[size:]
}

// formHeaders builds the public form's cache and framing policy.
func formHeaders(embedding any) map[string]string {
	ancestors := "*"
	if sources, specified := embedding.([]any); specified && len(sources) > 0 {
		allowed := make([]string, 0, len(sources))
		for _, source := range sources {
			value, ok := source.(string)
			if !ok || !validFrameSource(value) {
				allowed = []string{"'none'"}
				break
			}
			allowed = append(allowed, value)
		}
		ancestors = strings.Join(allowed, " ")
	}
	return map[string]string{
		"Content-Type":            "text/html; charset=utf-8",
		"Cache-Control":           "no-store",
		"Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; script-src https://challenges.cloudflare.com; frame-src https://challenges.cloudflare.com; connect-src https://challenges.cloudflare.com; form-action 'self'; frame-ancestors " + ancestors,
		"Referrer-Policy":         "strict-origin-when-cross-origin",
	}
}

// validFrameSource accepts a single CSP token without directive separators.
func validFrameSource(value string) bool {
	if value == "" {
		return false
	}
	for _, character := range value {
		if character <= 0x20 || character >= 0x7f || character == ';' || character == ',' {
			return false
		}
	}
	return true
}
