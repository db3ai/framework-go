package notes

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/events"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/health"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/mail"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/network"
	"github.com/db3ai/framework-go/notifications"
	"github.com/db3ai/framework-go/push"
	"github.com/db3ai/framework-go/requestcontext"
	"github.com/db3ai/framework-go/security"
	"github.com/db3ai/framework-go/serialization"
	"github.com/db3ai/framework-go/server"
	"github.com/db3ai/framework-go/storage"
	appurl "github.com/db3ai/framework-go/url"
	"github.com/db3ai/framework-go/validation"
	"github.com/db3ai/framework-go/websocket"
)

const sessionCookie = "db3_session"
const notesBodyLimit = 96 << 10

// HTTPOptions configures Notes identity, caching and optional assistant credits.
type HTTPOptions struct {
	// IdentityTable is selected when a fresh database is provisioned. An empty value uses the default.
	IdentityTable string
	// ReservedAdminEmail keeps the host-managed address out of public account registration.
	ReservedAdminEmail string
	// CountCache is drained by Close. A nil store selects bounded process memory.
	CountCache cache.Store
	// AssistantCredits enables prepaid accounting for the note assistant.
	AssistantCredits *billing.Credits
	// AssistantSkills lists trusted guides available to the note assistant.
	AssistantSkills []ai.AgentSkill
	// AssistantCreditLimit caps the assistant's quoted credits per run.
	AssistantCreditLimit uint32
	// AccountAllowance prices direct summaries against the owner's shared AI wallet.
	AccountAllowance bool
	// RenewSessionOnPasswordChange keeps the verified device signed in with a new session.
	RenewSessionOnPasswordChange bool
}

// HTTP runs the reference application as a net/http handler.
type HTTP struct {
	users                *auth.Service
	reservedAdminEmail   string
	renewPasswordSession bool
	googleClientID       string
	notes                *Store
	tableRelease         *db.TableRelease
	agent                *ai.Agent
	assistantProvider    ai.Provider
	text                 *ai.TextService
	summaryProviders     ai.ProviderSelection
	generation           *noteGeneration
	conversations        *ai.ConversationStore
	queuedAI             *ai.QueuedAgents
	assistantCredits     *ai.AgentCredits
	assistantSkills      []ai.AgentSkill
	accountAllowance     bool
	recovery             *recoveryDelivery
	mergeCipher          *security.Encryption
	origin               string
	links                appurl.Generator
	secure               bool
	pool                 *sql.DB
	healthChecks         *health.Health
	events               *events.Events
	flow                 *flows.Graph
	webhooks             *flows.Durable
	workflowFiles        *flows.FileDefinitionStore
	workflowEditor       *workflowEditor
	paymentWebhook       http.Handler
	media                *media.Manager
	resumableUploads     *media.ResumableUploads
	attachmentDisks      *storage.Disks
	browserCapture       *network.BrowserCapture
	attachmentMaxBytes   int64
	imageSlots           chan struct{}
	flowSetting          func(string) string
	counts               cache.Store
	previews             PreviewQueue
	previewSerializer    *serialization.Serializer
	sockets              *websocket.Hub
	socketHandler        http.Handler
	sessionSocket        http.Handler
	inboxSocket          http.Handler
	rooms                *notesRooms
	inbox                *inapp.Service
	notifications        *notifications.Service
	notificationSender   *mail.Service
	webPush              *push.Service
	machineSocket        http.Handler
	relayHandler         http.Handler
	controlSocket        http.Handler
	workerControl        *conversationControl
	workspaceSummary     *WorkspaceSummary
	workspacePlugins     *apps.Plugins
	workspaceIntegration *workspaceIntegration
	runtime              *apps.Runtime
	appAdmin             *OnlineApps
	previewSender        *websocket.Publisher
	conversationUpdates  *conversationPublisher
	importClient         *network.Client
}

// NewHTTP wires explicit dependencies. Maintenance is kept outside request handling.
func NewHTTP(pool *sql.DB, agent *ai.Agent, origin string) (*HTTP, error) {
	return NewHTTPWithCache(pool, agent, origin, nil)
}

// NewHTTPWithCache accepts an app-owned count cache. On success the HTTP
// application owns its shutdown. A nil store selects bounded process memory.
func NewHTTPWithCache(pool *sql.DB, agent *ai.Agent, origin string, counts cache.Store) (*HTTP, error) {
	return NewHTTPWithOptions(pool, agent, origin, HTTPOptions{CountCache: counts})
}

// NewHTTPWithOptions binds authentication, Notes records and service dependencies to one account model.
func NewHTTPWithOptions(pool *sql.DB, agent *ai.Agent, origin string, options HTTPOptions) (*HTTP, error) {
	parsed, err := parseOrigin(origin)
	if err != nil {
		return nil, err
	}
	links, err := appurl.New(appurl.Options{BaseURL: origin})
	if err != nil {
		return nil, err
	}
	users, err := auth.New(pool, 7*24*time.Hour)
	if err != nil {
		return nil, err
	}
	users, err = notesIdentity(users, options.IdentityTable)
	if err != nil {
		return nil, err
	}
	reservedAdminEmail := strings.ToLower(strings.TrimSpace(options.ReservedAdminEmail))
	if reservedAdminEmail != "" {
		users = users.WithProviderRegistrationPolicy(func(email string) bool {
			return email != reservedAdminEmail
		})
	}
	store, err := newStore(pool, users.IdentityTable())
	if err != nil {
		return nil, err
	}
	serializer, err := newPreviewSerializer(store.model)
	if err != nil {
		return nil, err
	}
	conversations, err := ai.NewConversationStore(pool)
	if err != nil {
		return nil, err
	}
	checks, err := health.New(health.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	if err := checks.Register("database", health.DatabaseCheck(pool)); err != nil {
		return nil, err
	}
	app := &HTTP{
		users: users, notes: store, agent: agent, conversations: conversations, origin: origin, links: links,
		secure: parsed.Scheme == "https", pool: pool, counts: options.CountCache, attachmentMaxBytes: MaxAttachmentBytes,
		accountAllowance: options.AccountAllowance, previewSerializer: serializer,
		reservedAdminEmail:   reservedAdminEmail,
		renewPasswordSession: options.RenewSessionOnPasswordChange,
		assistantSkills:      options.AssistantSkills,
		healthChecks:         checks,
		events:               new(events.Events),
	}
	if options.AssistantCredits != nil {
		app.assistantCredits = &ai.AgentCredits{
			Credits: options.AssistantCredits, Wallet: noteAssistantWallet, MaxPerRun: options.AssistantCreditLimit,
			StartsWithoutCredits: noteHandoffStartsWithoutCredits,
		}
	}
	if agent != nil {
		provider, ok := agent.Provider.(ai.TextProvider)
		if !ok && agent.Provider != nil {
			provider = plainSummaryProvider{provider: agent.Provider}
		}
		if provider != nil {
			app.text, err = ai.NewTextService(conversations, provider, agent.Model)
		}
		if err != nil {
			return nil, err
		}
	}
	if err := app.ConfigureNoteImport(""); err != nil {
		return nil, err
	}
	if err := app.configureRealtime(); err != nil {
		return nil, err
	}
	app.inbox, err = inapp.New(pool, inapp.Options{
		ResolveRecipient: users.ResolveRecipient,
		AuthorizeScope:   app.authorizeInbox,
		OnChanged:        app.inboxChanged,
	})
	if err != nil {
		return nil, err
	}
	app.queuedAI, err = app.noteQueue()
	if err != nil {
		return nil, err
	}
	if app.counts == nil {
		app.counts, err = cache.NewMemory(cache.MemoryOptions{DefaultTTL: 30 * time.Second, MaxValueBytes: 64})
		if err != nil {
			return nil, err
		}
	}
	return app, nil
}

// ConfigurePasswordSuspension installs the application's password policy before serving requests.
func (app *HTTP) ConfigurePasswordSuspension(policy auth.PasswordSuspensionOptions) error {
	users, err := app.users.WithPasswordSuspension(&policy)
	if err != nil {
		return err
	}
	app.users = users
	return nil
}

// Close drains the reference app's sockets and cache loaders before the host closes SQL.
func (app *HTTP) Close(ctx context.Context) error {
	app.events.Clear()
	app.importClient.CloseIdleConnections()
	return errors.Join(app.conversationUpdates.close(ctx), app.sockets.Close(ctx), app.counts.Close(ctx))
}

// Handler returns the reference application's request router.
func (app *HTTP) Handler() http.Handler {
	mux := http.NewServeMux()
	// handleJSON applies the route's transport budget before decoding or running its action.
	handleJSON := func(pattern string, maximum int64, handler http.HandlerFunc) {
		mux.Handle(pattern, server.WithBufferedJSONBodyLimit(handler, maximum))
	}
	mountNotesBrowser(mux)
	app.mountWorkflowDesigner(mux)
	app.mountBrowserClients(mux)
	mux.HandleFunc("GET /notes/{id}/view", app.viewNote)
	mux.HandleFunc("GET /guide", app.serveGuide)
	mux.HandleFunc("GET /guide/{path...}", app.serveGuide)
	mux.HandleFunc("GET "+guideAssetPrefix+"{path...}", serveGuideAsset)
	const webhookPattern = "POST " + flows.WebhookPrefix + "/{flow}/{trigger}"
	const formPattern = flows.WebhookPrefix + "/{flow}/{trigger}/form"
	const publishPattern = "POST " + notesPublishPath
	mux.Handle("GET /health", app.healthChecks)
	mux.HandleFunc("GET /healthz", app.legacyHealth)
	mux.HandleFunc("GET /api/config", app.config)
	handleJSON("POST /api/register", notesBodyLimit, app.register)
	handleJSON("POST /api/login", notesBodyLimit, app.login)
	handleJSON("POST /api/login/two-factor", notesBodyLimit, app.completeTwoFactor)
	app.mountPasskeys(mux, handleJSON)
	mux.HandleFunc("GET /api/account/preferences", app.requireUser(app.accountPreferences))
	handleJSON("POST /api/account/preferences", 32<<10, app.requireUser(app.accountPreferences))
	mux.HandleFunc("GET /api/account/sessions", app.listSessions)
	mux.HandleFunc("POST /api/account/sessions/{id}/revoke", app.revokeSession)
	mux.HandleFunc("POST /api/account/sessions/revoke-all", app.revokeAllSessions)
	mux.HandleFunc("GET /api/account/two-factor", app.requireUser(app.twoFactorStatus))
	mux.HandleFunc("POST /api/account/two-factor/start", app.startTwoFactor)
	handleJSON("POST /api/account/two-factor/confirm", notesBodyLimit, app.requireUser(app.confirmTwoFactor))
	handleJSON("POST /api/account/two-factor/recovery-codes", notesBodyLimit, app.requireUser(app.regenerateRecoveryCodes))
	handleJSON("POST /api/account/two-factor/disable", notesBodyLimit, app.requireUser(app.disableTwoFactor))
	mux.HandleFunc("GET /api/auth/providers", app.requireUser(app.listProviders))
	handleJSON("POST /api/auth/providers/{provider}", 32<<10, app.linkProvider)
	mux.HandleFunc("DELETE /api/auth/providers/{id}", app.unlinkProvider)
	handleJSON("POST /api/auth/sign-in/{provider}", 32<<10, app.signInWithProvider)
	handleJSON("POST /api/account/merge", notesBodyLimit, app.mergeAccounts)
	mux.HandleFunc("GET /api/account/merge", app.mergeSettings)
	handleJSON("POST /api/account/merge/source", 32<<10, app.proveMergeSource)
	mux.HandleFunc("DELETE /api/account/merge", app.cancelMerge)
	handleJSON("POST /api/password/reset", 32<<10, app.resetPassword)
	handleJSON("POST /api/account/password", 32<<10, app.changePassword)
	if app.recovery != nil {
		handleJSON("POST /api/password/forgot", 32<<10, app.requestPasswordReset)
	}
	mux.HandleFunc("POST /api/logout", app.requireUser(app.logout))
	mux.HandleFunc("GET /api/me", app.me)
	mux.Handle("GET /ws/notes", app.socketHandler)
	mux.Handle("GET "+notesSessionPath, app.sessionSocket)
	mux.Handle("GET /ws/inbox", app.inboxSocket)
	app.rooms.mount(app, mux)
	if app.workspacePlugins != nil {
		app.mountWorkspaces(mux)
	}
	mux.HandleFunc("GET /api/inbox", app.requireUser(app.readInbox))
	handleJSON("POST /api/inbox/demo", notesBodyLimit, app.requireUser(app.sendInboxDemo))
	handleJSON("POST /api/inbox/read", notesBodyLimit, app.requireUser(app.markInboxRead))
	handleJSON("POST /api/inbox/{item}", notesBodyLimit, app.requireUser(app.updateInbox))
	if app.notifications != nil {
		mux.HandleFunc("GET /api/notifications", app.requireUser(app.notificationHistory))
		handleJSON("PUT /api/notifications/preference", notesBodyLimit, app.requireUser(app.saveNotificationLevel))
		handleJSON("POST /api/notifications/demo", notesBodyLimit, app.requireUser(app.sendNotificationDemo))
	}
	if app.notificationSender != nil {
		handleJSON("POST /api/notifications/direct", notesBodyLimit, app.requireUser(app.sendNotificationDirect))
	}
	if app.webPush != nil {
		app.mountWebPushDevices(mux)
	}
	if app.machineSocket != nil {
		mux.Handle("GET "+notesMachinePath, app.machineSocket)
	}
	if app.relayHandler != nil {
		mux.Handle(publishPattern, app.relayHandler)
	}
	if app.controlSocket != nil {
		mux.Handle("GET "+notesControlPath, app.controlSocket)
	}
	mux.HandleFunc("GET /api/notes", app.requireUser(app.list))
	handleJSON("POST /api/notes/import", importBodyLimit, app.requireUser(app.importNote))
	mux.HandleFunc("GET /api/notes/stats", app.requireUser(app.stats))
	if app.previews != nil {
		handleJSON("POST /api/notes/{id}/previews", notesBodyLimit, app.requireNoteID(app.queuePreview))
		mux.HandleFunc("GET /api/notes/{id}/previews/{preview}", app.requireNoteID(app.readPreview))
	}
	handleJSON("POST /api/notes", notesBodyLimit, app.requireUser(app.create))
	mux.HandleFunc("GET /api/notes/{id}", app.requireNoteID(app.find))
	mux.HandleFunc("GET /api/notes/{id}/overview", app.requireNoteID(app.overview))
	handleJSON("PATCH /api/notes/{id}", notesBodyLimit, app.requireNoteID(app.patch))
	mux.HandleFunc("DELETE /api/notes/{id}", app.requireNoteID(app.remove))
	mux.HandleFunc("GET /api/notes/{id}/attachments", app.requireNoteID(app.attachments))
	mux.HandleFunc("GET /api/notes/{id}/attachment-tree", app.requireNoteID(app.attachmentTree))
	handleJSON("POST /api/notes/{id}/attachments/{fileId}/placements", 16_384, app.requireNoteID(app.placeAttachment))
	mux.HandleFunc("POST /api/notes/{id}/attachments", app.requireNoteID(app.attachments))
	mux.HandleFunc("POST /api/notes/{id}/attachments/image", app.requireNoteID(app.uploadReconstructedAttachment("")))
	mux.HandleFunc("POST /api/notes/{id}/public-images", app.requireNoteID(app.uploadReconstructedAttachment(storage.VisibilityPublic)))
	mux.HandleFunc("GET /api/notes/{id}/public-images/{fileId}", app.publicImage)
	handleJSON("POST /api/notes/{id}/attachments/capture", 4_096, app.requireNoteID(app.capturePageAttachment))
	mux.HandleFunc("GET /api/notes/{id}/attachments/{fileId}", app.requireNoteID(app.attachments))
	mux.HandleFunc("DELETE /api/notes/{id}/attachments/{fileId}", app.requireNoteID(app.attachments))
	mux.HandleFunc("GET /api/notes/{id}/attachments/{fileId}/image", app.requireNoteID(app.attachmentPreview))
	handleJSON("POST /api/notes/{id}/attachments/{fileId}/security-review", 1_024, app.requireNoteID(app.securityReview))
	handleJSON("POST /api/notes/{id}/summarise", 32<<10, app.requireNoteID(app.summarise))
	mux.HandleFunc("GET /api/notes/{id}/summaries", app.requireNoteID(app.summaryList))
	mux.HandleFunc("GET /api/notes/{id}/summaries/{conversationId}", app.requireNoteID(app.summaryHistory))
	handleJSON("POST /api/notes/{id}/embedding", notesBodyLimit, app.requireNoteID(app.generateEmbedding))
	handleJSON("POST /api/notes/{id}/embedding-index", notesBodyLimit, app.requireNoteID(app.indexEmbedding))
	handleJSON("POST /api/notes/{id}/related", notesBodyLimit, app.requireNoteID(app.relatedNotes))
	mux.HandleFunc("POST /api/notes/{id}/embedding-passages", app.requireNoteID(app.embeddingPassages))
	mux.HandleFunc("GET /api/notes/{id}/embedding/{requestId}", app.requireNoteID(app.retainedEmbedding))
	handleJSON("POST /api/notes/{id}/illustration", notesBodyLimit, app.requireNoteID(app.generateIllustration))
	handleJSON("POST /api/notes/{id}/conversation", notesBodyLimit, app.requireNoteID(app.converse))
	mux.HandleFunc("GET /api/notes/{id}/conversation", app.requireNoteID(app.listConversations))
	mux.HandleFunc("GET /api/notes/{id}/conversation/{conversationId}", app.requireNoteID(app.conversationHistory))
	mux.HandleFunc("GET /api/notes/{id}/conversation/{conversationId}/snapshot", app.requireNoteID(app.conversationSnapshot))
	mux.HandleFunc("GET /api/notes/{id}/conversation/{conversationId}/history", app.requireNoteID(app.conversationSnapshot))
	handleJSON("POST /api/notes/{id}/conversation/queue", notesBodyLimit, app.requireNoteID(app.queueQuestion))
	mux.HandleFunc("GET /api/notes/{id}/conversation/{conversationId}/runs/{requestId}", app.requireNoteID(app.readQueuedQuestion))
	mux.HandleFunc("GET /api/notes/{id}/conversation/{conversationId}/runs/{requestId}/usage", app.requireNoteID(app.readConversationUsage))
	mux.HandleFunc("POST /api/notes/{id}/conversation/{conversationId}/stop", app.requireNoteID(app.stopConversation))
	handleJSON("POST /api/notes/{id}/conversation/{conversationId}/steer", notesBodyLimit, app.requireNoteID(app.steerConversation))
	if app.flow != nil {
		handleJSON("POST /api/notes/{id}/workflow-preview", notesBodyLimit, app.requireNoteID(app.previewWorkflow))
	}
	if app.webhooks != nil {
		mux.Handle(webhookPattern, app.webhooks.WebhookHandler(app.flowSetting))
		forms := app.webhooks.FormHandler(flows.FormOptions{Setting: app.flowSetting})
		mux.Handle("GET "+formPattern, forms)
		mux.Handle("POST "+formPattern, forms)
	}
	if app.paymentWebhook != nil {
		mux.Handle(notesBillingWebhookPattern, app.paymentWebhook)
	}
	return server.WithBrowserJSONFormatting(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		// Socket authorization runs independently of the original upgrade request.
		if !strings.HasPrefix(request.URL.Path, "/ws/") {
			ctx := request.Context()
			if requestcontext.Current(ctx) == nil {
				ctx = requestcontext.WithScope(ctx, nil)
			}
			request = request.WithContext(app.users.WithRequestScope(ctx))
		}
		if request.URL.Path == "/api/notes" || strings.HasPrefix(request.URL.Path, "/api/notes/") {
			request = request.WithContext(db.WithQueryMonitorCategory(request.Context(), "notes"))
		}
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "same-origin")
		w.Header().Set("Cache-Control", "no-store")
		switch request.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
		default:
			if app.webhooks != nil || app.relayHandler != nil || app.paymentWebhook != nil || request.URL.Path == workspaceMCPPath {
				_, pattern := mux.Handler(request)
				// Workflow triggers and the worker receiver apply their own request authorization.
				if pattern == webhookPattern || pattern == "POST "+formPattern || pattern == publishPattern || pattern == notesBillingWebhookPattern ||
					pattern == "POST "+workspaceMCPPath {
					break
				}
			}
			origins := request.Header.Values("Origin")
			if len(origins) != 1 || origins[0] != app.origin {
				writeError(w, http.StatusForbidden, "Request origin is not allowed.")
				return
			}
		}
		mux.ServeHTTP(w, request)
	}))
}

// config returns public feature flags used by the Notes client.
func (app *HTTP) config(w http.ResponseWriter, _ *http.Request) {
	features := map[string]any{
		"name": "db3 Notes", "aiEnabled": app.agent != nil, "googleClientId": app.googleClientID,
		"passwordRecoveryEnabled": app.recovery != nil, "accountMergeEnabled": app.mergeCipher != nil,
	}
	if app.webPush != nil {
		features["webPushEnabled"] = true
	}
	if app.users.PasskeysEnabled() {
		features["passkeyEnabled"] = true
	}
	reply(w, http.StatusOK, features)
}

// legacyHealth serves the response used by existing Go Notes deployments.
func (app *HTTP) legacyHealth(w http.ResponseWriter, request *http.Request) {
	if app.healthChecks.Report(request.Context()).Status == health.Unhealthy {
		writeError(w, http.StatusServiceUnavailable, "database_unavailable")
		return
	}
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

type credentials struct {
	Email    string `json:"email"`
	Password string `json:"password"`
}

// register checks the public enrollment policy before creating a password account.
func (app *HTTP) register(w http.ResponseWriter, request *http.Request) {
	var input struct {
		credentials
		Name string `json:"name"`
	}
	if !decode(w, request, &input) || !input.validate(w) {
		return
	}
	if app.reservedAdminEmail != "" && strings.ToLower(strings.TrimSpace(input.Email)) == app.reservedAdminEmail {
		writeError(w, http.StatusForbidden, "Registration is unavailable for this address.")
		return
	}
	session, err := app.users.Register(browserSessionContext(request), input.Name, input.Email, input.Password)
	if err != nil {
		report(w, err)
		return
	}
	app.replySession(w, http.StatusCreated, session)
}

// login sets an opaque HttpOnly session cookie after verifying credentials.
func (app *HTTP) login(w http.ResponseWriter, request *http.Request) {
	var input credentials
	if !decode(w, request, &input) || !input.validate(w) {
		return
	}
	session, err := app.users.Login(browserSessionContext(request), input.Email, input.Password)
	if err != nil {
		if !writeFactorSignInError(w, err) {
			report(w, err)
		}
		return
	}
	app.replySession(w, http.StatusOK, session)
}

// logout revokes the cookie server-side before clearing it in the browser.
func (app *HTTP) logout(w http.ResponseWriter, request *http.Request, _ auth.User) {
	if cookie, err := request.Cookie(sessionCookie); err == nil {
		if err := app.users.Logout(request.Context(), cookie.Value); err != nil {
			report(w, err)
			return
		}
	}
	app.clearSession(w)
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// cookie applies consistent ownership and transport attributes to session state.
func (app *HTTP) cookie(value string) *http.Cookie {
	return &http.Cookie{Name: sessionCookie, Value: value, Path: "/", HttpOnly: true, Secure: app.secure, SameSite: http.SameSiteLaxMode}
}

// replySession issues the native app session in the same HTTP envelope as the starter.
func (app *HTTP) replySession(w http.ResponseWriter, status int, session auth.Session) {
	app.setSession(w, session)
	reply(w, status, map[string]bool{"ok": true})
}

// setSession writes the issued bearer with the browser's normal session attributes.
func (app *HTTP) setSession(w http.ResponseWriter, session auth.Session) {
	cookie := app.cookie(session.Token)
	if !session.ExpiresAt.IsZero() {
		cookie.Expires = session.ExpiresAt
		cookie.MaxAge = int(time.Until(session.ExpiresAt).Seconds())
	}
	http.SetCookie(w, cookie)
}

// requireUser resolves identity from the session store before calling an owned route.
func (app *HTTP) requireUser(handler func(http.ResponseWriter, *http.Request, auth.User)) http.HandlerFunc {
	return func(w http.ResponseWriter, request *http.Request) {
		user, err := app.requestUser(request)
		if err != nil {
			report(w, err)
			return
		}
		handler(w, request, user)
	}
}

// requestUser resolves the viewer from the current, live browser session.
func (app *HTTP) requestUser(request *http.Request) (auth.User, error) {
	session, err := app.requestSession(request)
	return session.User, err
}

// validate bounds the accepted credentials at the starter's HTTP boundary.
func (input credentials) validate(w http.ResponseWriter) bool {
	var field db.EmailField
	length := len(utf16.Encode([]rune(input.Password)))
	if length < 12 || length > 128 || field.Set(input.Email) != nil {
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
		return false
	}
	return true
}

// requireNoteID applies the starter's path format before running an owned route.
func (app *HTTP) requireNoteID(handler func(http.ResponseWriter, *http.Request, auth.User)) http.HandlerFunc {
	return app.requireUser(func(w http.ResponseWriter, request *http.Request, user auth.User) {
		if !db.ValidID(request.PathValue("id")) {
			writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
			return
		}
		handler(w, request, user)
	})
}

// me returns the current user's public projection.
func (app *HTTP) me(w http.ResponseWriter, request *http.Request) {
	var publicUser *auth.User
	user, err := app.requestUser(request)
	if err == nil {
		publicUser = &user
	} else if !errors.Is(err, auth.ErrSession) {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"user": publicUser})
}

// list returns the current user's readable records.
func (app *HTTP) list(w http.ResponseWriter, request *http.Request, user auth.User) {
	options, err := parseNoteList(request.URL.RawQuery)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Check the Notes list filters.")
		return
	}
	page, err := app.notes.listPage(request.Context(), user.ID, options)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, page)
}

// create inserts a note owned by the authenticated user.
func (app *HTTP) create(w http.ResponseWriter, request *http.Request, user auth.User) {
	title, body, ok := readNoteFields(w, request, false)
	if !ok {
		return
	}
	note, err := app.saveNote(request.Context(), user.ID, *title, *body)
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusCreated, map[string]any{"note": note})
}

// saveNote inserts an owned note and publishes its committed change.
func (app *HTTP) saveNote(ctx context.Context, owner, title, body string) (Note, error) {
	note, err := app.notes.Create(ctx, owner, title, body)
	if mysqlCode(err, 1452) {
		return Note{}, auth.ErrSession
	}
	if err != nil {
		return Note{}, err
	}
	_ = app.counts.Forget(noteCountKey(owner))
	if err := app.events.Dispatch(ctx, noteCreated{owner: owner, id: note.ID}); err != nil {
		return Note{}, err
	}
	return note, nil
}

// find returns a note only when it is owned by the requester.
func (app *HTTP) find(w http.ResponseWriter, request *http.Request, user auth.User) {
	note, err := app.notes.Find(request.Context(), user.ID, request.PathValue("id"))
	if err != nil {
		report(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"note": note})
}

// patch changes only supplied, non-null fields of an owned note.
func (app *HTTP) patch(w http.ResponseWriter, request *http.Request, user auth.User) {
	title, body, ok := readNoteFields(w, request, true)
	if !ok {
		return
	}
	note, err := app.notes.Patch(request.Context(), user.ID, request.PathValue("id"), title, body)
	if err != nil {
		report(w, err)
		return
	}
	publishNoteChange(request.Context(), app.sockets, user.ID, note.ID, "updated")
	reply(w, http.StatusOK, map[string]any{"note": note})
}

var noteWriteRules = noteModel.ValidationRules()

// readNoteFields validates the writable Notes fields and preserves omission on partial updates.
func readNoteFields(w http.ResponseWriter, request *http.Request, partial bool) (title, body *string, valid bool) {
	var input any
	if !readJSON(w, request, &input, 96<<10) {
		writeError(w, http.StatusBadRequest, "invalid_json")
		return nil, nil, false
	}
	fields, _ := input.(map[string]any)
	const invalidFields = "Check the supplied fields and their length limits."
	rules := noteWriteRules
	if partial {
		rules = make(validation.Rules, len(fields))
	}
	for name, value := range fields {
		fieldRules, writable := noteWriteRules[name]
		text, isText := value.(string)
		if !writable || !isText || strings.TrimSpace(text) == "" {
			writeError(w, http.StatusBadRequest, invalidFields)
			return nil, nil, false
		}
		if partial {
			rules[name] = fieldRules
		}
		if name == "title" {
			title = &text
		} else {
			body = &text
		}
	}
	if len(fields) == 0 || !validation.Validate(fields, rules).Valid() {
		writeError(w, http.StatusBadRequest, invalidFields)
		return nil, nil, false
	}
	return title, body, true
}

type optionalText struct{ value *string }

// UnmarshalJSON distinguishes a missing field from an explicit null.
func (text *optionalText) UnmarshalJSON(data []byte) error {
	if err := json.Unmarshal(data, &text.value); err != nil {
		return err
	}
	if text.value == nil {
		return errors.New("note fields require text")
	}
	return nil
}

// remove deletes only an owned note.
func (app *HTTP) remove(w http.ResponseWriter, request *http.Request, user auth.User) {
	if err := app.notes.Delete(request.Context(), user.ID, request.PathValue("id")); err != nil {
		if mysqlCode(err, 1451) {
			writeError(w, http.StatusConflict, "Remove this note's attachments first.")
		} else {
			report(w, err)
		}
		return
	}
	_ = app.counts.Forget(noteCountKey(user.ID))
	publishNoteChange(request.Context(), app.sockets, user.ID, request.PathValue("id"), "deleted")
	reply(w, http.StatusOK, map[string]bool{"ok": true})
}

// decode accepts one bounded JSON object and rejects trailing data.
func decode(w http.ResponseWriter, request *http.Request, destination any) bool {
	if !readJSON(w, request, destination, notesBodyLimit) {
		writeError(w, http.StatusBadRequest, "invalid_json")
		return false
	}
	return true
}

// readJSON reads one bounded strict object and lets the endpoint report its own input error.
func readJSON(w http.ResponseWriter, request *http.Request, destination any, maximum int64) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, request.Body, maximum))
	decoder.DisallowUnknownFields()
	return decoder.Decode(destination) == nil && errors.Is(decoder.Decode(new(any)), io.EOF)
}

// reply produces a private JSON response.
func reply(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if w.Header().Get("Cache-Control") == "" {
		w.Header().Set("Cache-Control", "no-store")
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if err := server.WriteJSON(w, status, data); err != nil {
		server.RecordHTTPError(w, err)
	}
}

// writeError emits a stable application error without rejected values.
func writeError(w http.ResponseWriter, status int, message string) {
	reply(w, status, map[string]string{"message": message})
}

// report maps public service errors to HTTP without exposing SQL or provider diagnostics.
func report(w http.ResponseWriter, err error) {
	var field *db.FieldError
	switch {
	case errors.As(err, &field):
		writeError(w, http.StatusBadRequest, "Check the supplied fields and their length limits.")
	case errors.Is(err, auth.ErrCredentials):
		writeError(w, http.StatusUnauthorized, "Email or password is incorrect.")
	case errors.Is(err, auth.ErrPasswordSuspended):
		reply(w, http.StatusTooManyRequests, map[string]string{"error": "too_many_attempts", "message": auth.ErrPasswordSuspended.Error()})
	case errors.Is(err, auth.ErrSession):
		writeError(w, http.StatusUnauthorized, "Please sign in.")
	case errors.Is(err, auth.ErrEmailTaken):
		writeError(w, http.StatusConflict, "An account with that email already exists. Try signing in.")
	case IsMissing(err):
		writeError(w, http.StatusNotFound, "Note not found.")
	default:
		server.RecordHTTPError(w, err)
		writeError(w, http.StatusInternalServerError, "The request could not be completed.")
	}
}
