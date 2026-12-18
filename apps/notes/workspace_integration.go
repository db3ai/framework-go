package notes

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/mail"
	"github.com/db3ai/framework-go/security"
)

const workspaceIntegrationPath = "/api/note-workspaces/{organization}/integration"

type workspaceIntegration struct {
	model   *db.Model
	from    string
	baseURL string
}

type workspaceIntegrationSettings struct {
	WorkspaceID string `json:"workspaceId"`
	APIKey      string `json:"apiKey"`
}

// WithWorkspaceIntegration uses the host's stable cipher for private per-workspace mail settings.
func (app *HTTP) WithWorkspaceIntegration(cipher *security.Encryption, from, baseURL string) (*HTTP, error) {
	settings, err := db.EncryptedJSON("integrationSettings", cipher, db.EncryptedJSONOptions{
		Column: "integration_settings", SelectExplicitly: true,
	})
	if err != nil {
		return nil, err
	}
	model, err := db.DefineModel(db.ModelOptions{
		Table: "notes_workspaces", Primary: "id",
		Fields: []db.Field{
			db.ULID("id", "id", false),
			db.Text("owner", db.TextOptions{Required: true, Max: 26}),
			db.Text("memo", db.TextOptions{Max: 4096}),
			settings,
		},
	})
	if err != nil {
		return nil, err
	}
	configured := *app
	configured.workspaceIntegration = &workspaceIntegration{
		model: model, from: strings.TrimSpace(from), baseURL: strings.TrimSpace(baseURL),
	}
	return &configured, nil
}

// mountWorkspaceIntegration keeps credential and mail actions on the owner-authenticated host API.
func (app *HTTP) mountWorkspaceIntegration(mux *http.ServeMux) {
	mux.HandleFunc("GET "+workspaceIntegrationPath, app.requireUser(app.integrationStatus))
	mux.HandleFunc("PUT "+workspaceIntegrationPath, app.requireUser(app.saveIntegrationSettings))
	mux.HandleFunc("POST "+workspaceIntegrationPath+"/send-memo", app.requireUser(app.sendWorkspaceMemo))
}

// integrationQuery checks both owner and feature admission, then scopes model operations to that owner.
func (app *HTTP) integrationQuery(w http.ResponseWriter, r *http.Request, actor auth.User) (db.Query, bool) {
	id := r.PathValue("organization")
	if err := app.admitWorkspaceMemo(r.Context(), id, actor.ID); err != nil {
		workspaceRouteError(w, err)
		return db.Query{}, false
	}
	if app.workspaceIntegration == nil {
		writeError(w, http.StatusServiceUnavailable, "Workspace memo email is unavailable.")
		return db.Query{}, false
	}
	scoped := app.workspaceIntegration.model.Query(app.pool).Where("id", id).Where("owner", actor.ID)
	return scoped, true
}

// integrationStatus reports whether a credential exists without hydrating the protected document.
func (app *HTTP) integrationStatus(w http.ResponseWriter, r *http.Request, actor auth.User) {
	query, ok := app.integrationQuery(w, r, actor)
	if !ok {
		return
	}
	count, err := query.WhereNotNull("integrationSettings").Count(r.Context())
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]bool{"configured": count > 0})
}

// saveIntegrationSettings updates only the encrypted field and leaves ownership in the SQL predicate.
func (app *HTTP) saveIntegrationSettings(w http.ResponseWriter, r *http.Request, actor auth.User) {
	query, ok := app.integrationQuery(w, r, actor)
	if !ok {
		return
	}
	var input struct {
		APIKey json.RawMessage `json:"apiKey"`
	}
	var key *string
	if !readJSON(w, r, &input, 4096) || json.Unmarshal(input.APIKey, &key) != nil ||
		key != nil && !validWorkspaceAPIKey(*key) {
		writeError(w, http.StatusBadRequest, "Enter a valid integration key or null.")
		return
	}
	var settings any
	if key != nil {
		settings = workspaceIntegrationSettings{WorkspaceID: r.PathValue("organization"), APIKey: *key}
	}
	updated, err := query.Patch(r.Context(), map[string]any{"integrationSettings": settings})
	if err != nil {
		report(w, err)
		return
	}
	if updated == 0 {
		count, err := query.Count(r.Context())
		if err != nil {
			report(w, err)
			return
		}
		if count == 0 {
			writeError(w, http.StatusNotFound, "Workspace not found.")
			return
		}
	}
	reply(w, http.StatusOK, map[string]bool{"configured": key != nil})
}

// validWorkspaceAPIKey accepts a bounded, non-space ASCII credential suitable for an auth header.
func validWorkspaceAPIKey(key string) bool {
	return len(key) > 0 && len(key) <= 512 && !strings.ContainsFunc(key, func(character rune) bool {
		return character < '!' || character > '~'
	})
}

// sendWorkspaceMemo loads the memo and private credential together, then sends to the signed-in owner.
func (app *HTTP) sendWorkspaceMemo(w http.ResponseWriter, r *http.Request, actor auth.User) {
	query, ok := app.integrationQuery(w, r, actor)
	if !ok {
		return
	}
	integration := app.workspaceIntegration
	if integration.from == "" {
		writeError(w, http.StatusServiceUnavailable, "Workspace memo email is unavailable.")
		return
	}
	record, err := query.Select("memo", "integrationSettings").First(r.Context())
	if errors.Is(err, sql.ErrNoRows) {
		writeError(w, http.StatusNotFound, "Workspace not found.")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "The request could not be completed.")
		return
	}
	data, _, err := record.EncryptedJSON("integrationSettings")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "The request could not be completed.")
		return
	}
	defer clear(data)
	var settings workspaceIntegrationSettings
	if len(data) == 0 || json.Unmarshal(data, &settings) != nil ||
		settings.WorkspaceID != r.PathValue("organization") || !validWorkspaceAPIKey(settings.APIKey) {
		writeError(w, http.StatusConflict, "Configure the workspace integration first.")
		return
	}
	body, _ := record.Value("memo")
	memo, _ := body.(string)
	if strings.TrimSpace(memo) == "" {
		writeError(w, http.StatusConflict, "Save a memo before sending it.")
		return
	}
	if actor.Email == "" {
		writeError(w, http.StatusConflict, "The workspace owner needs an email address.")
		return
	}
	if err := integration.send(r, settings.APIKey, actor.Email, memo); err != nil {
		writeError(w, http.StatusBadGateway, "The workspace memo could not be sent.")
		return
	}
	reply(w, http.StatusAccepted, map[string]bool{"accepted": true})
}

// send delegates one accepted memo email to the existing Resend adapter.
func (integration *workspaceIntegration) send(r *http.Request, apiKey, recipient, memo string) error {
	transport, err := mail.NewResendTransport(apiKey, integration.baseURL)
	if err != nil {
		return err
	}
	sender, err := mail.New(integration.from, transport)
	if err != nil {
		return err
	}
	_, err = sender.Send(r.Context(), mail.Message{To: []string{recipient}, Subject: "Workspace memo", Text: memo})
	return err
}
