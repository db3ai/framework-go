package flows

import (
	"bytes"
	"encoding/json"
	"html/template"
	"regexp"
	"strings"
	"unicode"
)

const formTemplate = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>{{.Title}}</title>
<style>
:root{color-scheme:light dark}body{margin:0;padding:20px 16px;font:15px/1.5 system-ui,sans-serif}main{max-width:560px;margin:auto}
h1{font-size:20px}form{display:grid;gap:12px}label{display:grid;gap:4px;font-weight:600}.check{display:flex;align-items:center;gap:8px}
input,textarea,button{font:inherit}input,textarea{box-sizing:border-box;padding:8px;border:1px solid;border-radius:6px;width:100%}.check input{width:auto}
button{justify-self:start;padding:8px 16px}.hp{position:absolute;left:-10000px;width:1px;height:1px;overflow:hidden}.error{font-weight:600}
</style>
{{if .SiteKey}}<script src="https://challenges.cloudflare.com/turnstile/v0/api.js" async defer></script>{{end}}
</head><body><main>
{{if .Done}}<h1>{{.Heading}}</h1>{{else}}
<h1>{{.Heading}}</h1>
{{if .Intro}}<p>{{.Intro}}</p>{{end}}
{{if .Message}}<p role="alert" class="error">{{.Message}}</p>{{end}}
<form method="post" action="{{.Action}}">
{{range .Fields}}
{{if .Checkbox}}<label class="check" for="f-{{.Name}}"><input id="f-{{.Name}}" type="checkbox" name="{{.Name}}"{{if .Checked}} checked{{end}}> {{.Label}}</label>
{{else}}<label for="f-{{.Name}}">{{.Label}}{{if .Rows}}
<textarea id="f-{{.Name}}" name="{{.Name}}" rows="{{.Rows}}"{{if .Required}} required{{end}}{{if .Placeholder}} placeholder="{{.Placeholder}}"{{end}}>{{.Value}}</textarea>
{{else}}<input id="f-{{.Name}}" type="{{.Type}}" name="{{.Name}}" value="{{.Value}}" autocomplete="{{.Autocomplete}}"{{if .Required}} required{{end}}{{if .Placeholder}} placeholder="{{.Placeholder}}"{{end}}>{{end}}</label>{{end}}
{{end}}
<div class="hp" aria-hidden="true"><label>Website<input name="_website" tabindex="-1" autocomplete="off"></label></div>
{{if .SiteKey}}<div class="cf-turnstile" data-sitekey="{{.SiteKey}}"></div>{{end}}
<button type="submit">{{.Submit}}</button>
</form>{{end}}</main></body></html>`

var hostedFormTemplate = template.Must(template.New("workflow-form").Parse(formTemplate))
var fieldWordBoundary = regexp.MustCompile(`([a-z])([A-Z])`)
var longFieldName = regexp.MustCompile(`(?i)message|comment|description|notes?|body|details`)
var nameField = regexp.MustCompile(`(?i)^name$|full.?name`)

// formDocument carries unescaped text into Go's context-aware HTML template.
type formDocument struct {
	Title, Heading, Intro, Submit, Message, Action, SiteKey string
	Fields                                                  []formField
	Done                                                    bool
}

// formField is the display projection of one schema field and submitted value.
type formField struct {
	Name, Label, Type, Autocomplete, Placeholder, Value string
	Checkbox, Checked, Required                         bool
	Rows                                                int
}

// renderForm renders the initial form or the 422 form with the submitted values.
func renderForm(definition Definition, settings formSettings, request FormSubmission, message string) (FormResponse, error) {
	title := settings.title
	if title == "" {
		title = definition.Title
	}
	if title == "" {
		title = definition.Name
	}
	submit := settings.submit
	if submit == "" {
		submit = "Send"
	}
	document := formDocument{
		Title: title, Heading: title, Intro: settings.intro, Submit: submit, SiteKey: settings.siteKey,
		Action: request.Action, Message: message, Fields: make([]formField, 0, len(settings.fields)),
	}
	for _, name := range settings.fields {
		document.Fields = append(document.Fields, displayField(name, definition.Inputs[name], request.Fields[name]))
	}
	status := 200
	if message != "" {
		status = 422
	}
	return renderFormDocument(settings, status, document)
}

// renderFormDone writes the same confirmation for accepted and honeypot posts.
func renderFormDone(settings formSettings) (FormResponse, error) {
	title, heading := settings.title, settings.thanks
	if title == "" {
		title = "Thank you"
	}
	if heading == "" {
		heading = "Thank you. We have your message."
	}
	return renderFormDocument(settings, 200, formDocument{Title: title, Heading: heading, Done: true})
}

// renderFormDocument applies the form's public headers to its escaped HTML.
func renderFormDocument(settings formSettings, status int, document formDocument) (FormResponse, error) {
	var output bytes.Buffer
	if err := hostedFormTemplate.Execute(&output, document); err != nil {
		return FormResponse{}, err
	}
	return FormResponse{Status: status, Headers: settings.headers, HTML: output.String()}, nil
}

// displayField selects an input control using the schema and editor hints.
func displayField(name string, definition Field, value string) formField {
	var editor struct {
		Label       *string
		Placeholder string
		Rows        *int
	}
	_ = json.Unmarshal(definition.Editor, &editor)
	label := humanizeField(name)
	if editor.Label != nil {
		label = *editor.Label
	}
	field := formField{
		Name: name, Label: label, Type: "text", Autocomplete: "on", Value: value,
		Required: definition.Required, Placeholder: editor.Placeholder,
	}
	if definition.Type == "boolean" {
		field.Checkbox, field.Checked = true, value == "on"
		return field
	}
	if (editor.Rows != nil && *editor.Rows > 1) || longFieldName.MatchString(name) {
		field.Rows = 5
		if editor.Rows != nil && *editor.Rows > 0 {
			field.Rows = *editor.Rows
		}
		return field
	}
	lower := strings.ToLower(name)
	email := strings.Contains(lower, "email") || strings.Contains(lower, "e-mail")
	telephone := strings.Contains(lower, "phone") || strings.Contains(lower, "tel")
	switch {
	case definition.Type == "number":
		field.Type = "number"
	case email:
		field.Type = "email"
	case telephone:
		field.Type = "tel"
	}
	switch {
	case email:
		field.Autocomplete = "email"
	case nameField.MatchString(name):
		field.Autocomplete = "name"
	case telephone:
		field.Autocomplete = "tel"
	}
	return field
}

// humanizeField turns a source key into its default form label.
func humanizeField(name string) string {
	name = fieldWordBoundary.ReplaceAllString(name, "${1} ${2}")
	words := strings.FieldsFunc(strings.ToLower(name), func(character rune) bool {
		return character == '-' || character == '_' || unicode.IsSpace(character)
	})
	if len(words) > 0 {
		characters := []rune(words[0])
		characters[0] = unicode.ToUpper(characters[0])
		words[0] = string(characters)
	}
	return strings.Join(words, " ")
}
