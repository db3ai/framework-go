// Package launcher runs Notes with the optional providers its executable selects.
package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/db3ai/framework-go/agentguide"
	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/billing"
	"github.com/db3ai/framework-go/cache"
	"github.com/db3ai/framework-go/config"
	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/logging"
	"github.com/db3ai/framework-go/media"
	"github.com/db3ai/framework-go/queue"
	"github.com/db3ai/framework-go/security"
	"github.com/db3ai/framework-go/server"
)

// Drivers lists the optional adapters linked into the Notes executable.
type Drivers struct {
	S3           S3Factory
	RedisCache   RedisCacheFactory
	RedisPreview RedisPreviewFactory
}

// Run starts Notes with local caching and an optional attachment disk adapter.
func Run(openS3 S3Factory) error {
	return RunWithDrivers(Drivers{S3: openS3})
}

// RunWithDrivers resolves configuration and owns the server, cache, disks and SQL pool.
func RunWithDrivers(drivers Drivers) (runErr error) {
	arguments := os.Args[1:]
	if len(arguments) > 0 && arguments[0] == "security:ensure-key" {
		if len(arguments) != 1 {
			return errors.New("use security:ensure-key")
		}
		key, err := security.EnsureAppKey()
		if err != nil {
			return err
		}
		if _, err := security.EncryptionFromKey(key); err != nil {
			return err
		}
		_, err = fmt.Fprintln(os.Stdout, "Application key is configured.")
		return err
	}
	if len(arguments) > 0 && (arguments[0] == "repl" || arguments[0] == "repl:bridge") {
		return runNotesRepl(arguments, drivers)
	}
	if len(arguments) > 0 && arguments[0] == "db3-agents" {
		return agentguide.Run(".", arguments[1:], os.Stdout)
	}
	if len(arguments) > 0 && arguments[0] == "notes:resolve-local-time" {
		return resolveLocalTime(arguments[1:])
	}
	if len(arguments) > 0 && arguments[0] == "notes:proxy-routes" {
		return inspectProxyRoutes(arguments[1:])
	}
	if len(arguments) > 0 && arguments[0] == "notes:browser-check" {
		return runBrowserCheck(arguments[1:])
	}
	if len(arguments) > 0 && arguments[0] == "notes:browser-proxy" {
		return runBrowserProxy(arguments[1:])
	}
	if len(arguments) > 0 && arguments[0] == "db:schema-inspect" {
		return inspectSchema(arguments[1:])
	}
	if len(arguments) > 0 && arguments[0] == "db:make-migration" {
		return makeModelMigration(arguments[1:])
	}
	var exactSchemaCheck bool
	if len(arguments) > 0 && (arguments[0] == "db:migrate" || arguments[0] == "db:check") {
		exactSchemaCheck = arguments[0] == "db:check"
		command := "-migrate"
		if exactSchemaCheck {
			command = "-migrate-plan"
		}
		arguments = append([]string{command}, arguments[1:]...)
	}
	var queueWorker *queue.WorkerCommand
	if len(arguments) > 0 && (arguments[0] == "queue:work" || arguments[0] == "queue") {
		command, err := parseNotesWorker(arguments[1:])
		if err != nil {
			return err
		}
		if command.Help {
			fmt.Fprintln(os.Stdout, queue.WorkerHelp)
			return nil
		}
		if err := checkConsoleWorkerBackend(drivers.RedisPreview); err != nil {
			return err
		}
		queueWorker = &command
		arguments = []string{"-role=worker"}
	}
	if len(arguments) > 0 && strings.HasPrefix(arguments[0], "scheduler:") {
		return runSchedulerCommand(arguments, drivers.RedisPreview)
	}
	if len(arguments) > 0 && strings.HasPrefix(arguments[0], "queue:") {
		return runQueueCommand(arguments, drivers.RedisPreview)
	}
	if len(arguments) > 0 && strings.HasPrefix(arguments[0], "apps:") {
		return runAppsCommand(arguments)
	}
	if len(arguments) > 0 && (arguments[0] == "notes:provider-budget:reconcile" || arguments[0] == "notes:provider-budget:recover-legacy") {
		return reconcileOutputBudget(arguments[0], arguments[1:])
	}
	if len(arguments) > 0 && strings.HasPrefix(arguments[0], "notes:usage:") {
		return runUsageCommand(arguments)
	}
	if len(arguments) > 0 && arguments[0] == "notes:intercom" {
		return runIntercomCommand(arguments[1:])
	}
	if len(arguments) > 0 && arguments[0] == "notes:invoices" {
		return runInvoiceCommand(arguments[1:])
	}
	if len(arguments) > 0 && arguments[0] == "notes:credits" {
		return runCreditCommand(arguments[1:])
	}
	var handoff []string
	var handoffImage string
	handoffPreview := len(arguments) > 0 && arguments[0] == "notes:handoff-preview"
	if handoffPreview || len(arguments) > 0 && arguments[0] == "notes:handoff" {
		usage := "notes:handoff OWNER NOTE [QUEUE_KEY] [--image=FILE_ID]"
		if handoffPreview {
			usage = "notes:handoff-preview OWNER NOTE [--image=FILE_ID]"
		}
		if len(arguments) == 2 && arguments[1] == "--help" {
			fmt.Println(usage)
			return nil
		}
		if image, ok := strings.CutPrefix(arguments[len(arguments)-1], "--image="); ok {
			if image == "" {
				return fmt.Errorf("use %s", usage)
			}
			handoffImage = image
			arguments = arguments[:len(arguments)-1]
		}
		if len(arguments) != 3 && (handoffPreview || len(arguments) != 4 || arguments[3] == "") {
			return fmt.Errorf("use %s", usage)
		}
		handoff = append(arguments[1:], "")
		arguments = nil
	}
	if len(arguments) > 0 && arguments[0] == "agents:history" {
		return runAgentHistory(arguments[1:])
	}
	var agentRun *agentCommand
	if len(arguments) > 0 && arguments[0] == "agents:run" {
		if len(arguments) == 2 && arguments[1] == "--help" {
			fmt.Println("agents:run AGENT --message TEXT [--context JSON] [--conversation ID]")
			return nil
		}
		agentRun = &agentCommand{output: json.NewEncoder(os.Stdout)}
		invocation, invalid := ai.ParseConsoleInvocation(arguments[1:])
		if invalid != nil {
			return agentRun.fail(invalid.Code, invalid.Message)
		}
		agentRun.invocation = invocation
		arguments = nil
		defer func() { runErr = agentRun.reportStartupError(runErr) }()
	}
	offlineSchema := registerSchemaFlags(flag.CommandLine)
	address := flag.String("listen", net.JoinHostPort(defaultEnvironment("HOST", "127.0.0.1"), defaultEnvironment("PORT", "3000")), "HTTP address")
	role := flag.String("role", "all", "Run all roles, web or worker")
	migrate := flag.Bool("migrate", false, "Apply schema migrations and exit")
	baselineMatching := flag.Bool("baseline-if-matching", false, "Record an existing Notes schema when its reviewed baseline matches")
	plan := flag.Bool("migrate-plan", false, "Print the pending migration plan and exit")
	check := flag.Bool("migrate-check", false, "Check schema compatibility and exit")
	notificationOnce := flag.Bool("notification-once", false, "Process one available Notes notification, then exit")
	recoveryOnce := flag.Bool("recovery-once", false, "Process one available Notes password recovery job, then exit")
	summaryOnce := flag.Bool("workspace-summary-once", false, "Process one available Notes workspace summary, then exit")
	allowContract := flag.Bool("allow-contract", false, "Allow reviewed contract migrations when applying schema changes")
	listAgents := flag.Bool("agents-list", false, "Print the JSON catalogue of agents and tools, then exit")
	origin := flag.String("origin", defaultEnvironment("APP_ORIGIN", "http://127.0.0.1:3000"), "Browser-facing origin without a trailing slash")
	var workflowPath string
	var workflowTriggers bool
	if queueWorker == nil || queueDriver() == "database" {
		workflowPath = os.Getenv("DB3_NOTES_FLOW_FILE")
		workflowTriggers = os.Getenv("DB3_NOTES_WORKFLOW_WEBHOOKS") == "1"
	}
	workflow := flag.String("workflow", workflowPath, "Path to the Notes workflow file or directory")
	webhooks := flag.Bool("workflow-webhooks", workflowTriggers, "Enable durable workflow triggers")
	if err := flag.CommandLine.Parse(arguments); err != nil {
		return err
	}
	if flag.NArg() > 0 {
		return errors.New("unexpected command-line argument")
	}
	if *listAgents {
		if flag.NFlag() != 1 {
			return errors.New("use -agents-list on its own")
		}
		catalogue, err := notes.AgentCatalog(ai.NewFileAgentStore("db3/agents"))
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(catalogue)
	}
	if *role != "all" && *role != "web" && *role != "worker" {
		return errors.New("select all, web or worker as the Notes role")
	}
	if (*migrate && (*plan || *check)) || (*plan && *check) || (*allowContract && !*migrate) {
		return errors.New("select one schema operation and use -allow-contract only with -migrate")
	}
	if *baselineMatching && !*migrate {
		return errors.New("use --baseline-if-matching with db:migrate")
	}
	schemaOnly := *migrate || *plan || *check
	attachmentBytes, _ := config.ProcessEnv().String("DB3_NOTES_ATTACHMENT_MAX_BYTES")
	settings := config.New(config.Values{"notes": config.Values{"attachmentMaxBytes": attachmentBytes}})
	if err := offlineSchema.validate(schemaOnly); err != nil {
		return err
	}
	identityTable := os.Getenv("DB3_NOTES_IDENTITY_TABLE")
	if offlineSchema.active() {
		return offlineSchema.run(os.Stdout, identityTable)
	}
	tableRelease, err := db.LoadTableRelease(".")
	if err != nil {
		return err
	}
	if *webhooks && *workflow == "" {
		return errors.New("-workflow-webhooks requires a -workflow path")
	}
	if !schemaOnly && *role != "worker" && agentRun == nil && handoff == nil {
		if err := notes.CheckListenerOrigin(*origin, *address); err != nil {
			return err
		}
	}
	pool, closeDatabase, err := openDatabase()
	if err != nil {
		return err
	}
	defer closeDatabase()
	pool.SetMaxOpenConns(8)
	pool.SetMaxIdleConns(4)
	startup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := pool.PingContext(startup); err != nil {
		return errors.New("could not connect to MariaDB")
	}
	manager, err := apps.New(pool, notes.AppCatalogue()...)
	if err != nil {
		return err
	}
	var runtime *apps.Runtime
	var managedRuntime bool
	if !schemaOnly {
		runtime, err = manager.StartRuntime(startup)
		if err != nil {
			return err
		}
		defer func() {
			if !managedRuntime {
				runErr = errors.Join(runErr, closeRuntime(runtime))
			}
		}()
	}

	var credits *billing.Credits
	var accountCredits *billing.Credits
	var assistantCreditLimit uint32
	assistantCredits := !schemaOnly && os.Getenv("DB3_NOTES_AI_CREDITS") == "1"
	accountAllowance := !schemaOnly && os.Getenv("DB3_NOTES_AI_ACCOUNT_ALLOWANCE") == "1"
	if assistantCredits || accountAllowance {
		service, err := openAssistantCredits(pool)
		if err != nil {
			return err
		}
		if assistantCredits {
			credits = service
		}
		if accountAllowance {
			accountCredits = service
		}
	}
	if assistantCredits {
		assistantCreditLimit, err = readAssistantCreditLimit()
		if err != nil {
			return err
		}
	}
	var agent *ai.Agent
	var assistantSkills []ai.AgentSkill
	var profiles notesProviderProfiles
	if !schemaOnly {
		profiles, err = readNotesProviderProfiles()
		if err != nil {
			return err
		}
		agent, err = configuredNotesAgent(pool, profiles, notes.NoteAccountAllowance(accountCredits))
		if err != nil {
			return err
		}
		assistantSkills, err = configuredNotesSkills()
		if err != nil {
			return err
		}
	}
	var counts cache.Store
	if !schemaOnly {
		counts, err = openCountCache(startup, drivers.RedisCache)
		if err != nil {
			return err
		}
	}
	app, err := notes.NewHTTPWithOptions(pool, agent, *origin, notes.HTTPOptions{
		IdentityTable: identityTable, ReservedAdminEmail: os.Getenv("APP_ADMIN_EMAIL"), CountCache: counts, AssistantCredits: credits,
		AssistantCreditLimit: assistantCreditLimit, AccountAllowance: accountAllowance, AssistantSkills: assistantSkills,
		RenewSessionOnPasswordChange: os.Getenv("DB3_NOTES_RENEW_SESSION_ON_PASSWORD_CHANGE") == "1",
	})
	if err != nil {
		if counts != nil {
			return errors.Join(err, counts.Close(startup))
		}
		return err
	}
	defer func(runtime *notes.HTTP) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		runErr = errors.Join(runErr, runtime.Close(ctx))
	}(app)
	app, err = app.WithModelMigrations(".")
	if err != nil {
		return err
	}
	policy, err := passwordSuspension()
	if err != nil {
		return err
	}
	var google *auth.GoogleOptions
	if !schemaOnly && *role != "worker" && agentRun == nil && handoff == nil {
		google, err = googleSignIn(*origin, *address)
		if err != nil {
			return err
		}
	}
	if err := app.ConfigureSignIn(policy, google); err != nil {
		return err
	}
	if !schemaOnly {
		if err := app.ConfigureProviderSelections(profiles.summary, profiles.assistant); err != nil {
			return err
		}
		if secret := os.Getenv("DB3_NOTES_STRIPE_WEBHOOK_SECRET"); secret != "" {
			pricing, err := readCreditPricing()
			if err != nil {
				return err
			}
			if err := app.ConfigureStripeInvoiceWebhook(pricing, secret, os.Getenv("DB3_NOTES_STRIPE_API_KEY"), os.Getenv("DB3_NOTES_STRIPE_API_ORIGIN")); err != nil {
				return err
			}
		}
	}
	if err := app.ConfigureGeneration(os.Getenv("DB3_NOTES_EMBEDDING_MODEL"), os.Getenv("DB3_NOTES_IMAGE_MODEL")); err != nil {
		return err
	}
	if err := app.ConfigureNoteImport(strings.TrimSpace(os.Getenv("DB3_NOTES_IMPORT_ORIGIN"))); err != nil {
		return err
	}
	if worker := strings.TrimSpace(os.Getenv("DB3_NOTES_CAPTURE_WORKER")); worker != "" {
		if err := app.ConfigureBrowserCapture(worker, os.Getenv("DB3_NOTES_CAPTURE_TOKEN"), strings.TrimSpace(os.Getenv("DB3_NOTES_CAPTURE_ORIGIN"))); err != nil {
			return err
		}
	}
	var cipher *security.Encryption
	key, err := security.ReadAppKey(".")
	if err != nil {
		return err
	}
	if key != "" {
		cipher, err = security.EncryptionFromKey(key)
		if err != nil {
			return err
		}
		app = app.WithTwoFactor(cipher)
		app, err = app.WithWorkspaceIntegration(cipher, os.Getenv("DB3_NOTES_INTEGRATION_FROM"), os.Getenv("DB3_NOTES_INTEGRATION_BASE_URL"))
		if err != nil {
			return err
		}
	}
	if os.Getenv("DB3_NOTES_PASSKEYS") == "1" {
		app, err = app.WithPasskeys(cipher)
		if err != nil {
			return err
		}
	}
	recoveryOutbox := os.Getenv("DB3_NOTES_RECOVERY_OUTBOX")
	recoveryProvider := os.Getenv("DB3_NOTES_RECOVERY_PROVIDER")
	recoveryEnabled := recoveryOutbox != "" || recoveryProvider != ""
	if recoveryEnabled {
		host, _, err := net.SplitHostPort(*address)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			return errors.New("the Notes recovery demo requires a loopback IP listener")
		}
		switch {
		case recoveryOutbox != "" && recoveryProvider != "":
			return errors.New("select a Notes recovery outbox or provider")
		case recoveryProvider != "":
			sender, from, err := openLoopbackMail(recoveryProvider)
			if err != nil {
				return err
			}
			app, err = app.WithRecoveryMail(recoveryProvider, sender, from, cipher)
			if err != nil {
				return err
			}
		default:
			app, err = app.WithRecoveryOutbox(recoveryOutbox)
		}
		if err != nil {
			return err
		}
	}
	notificationOutbox := os.Getenv("DB3_NOTES_NOTIFICATION_OUTBOX")
	notificationProvider := os.Getenv("DB3_NOTES_NOTIFICATION_PROVIDER")
	pushEnabled := os.Getenv("DB3_NOTES_WEB_PUSH") == "1"
	if pushEnabled {
		if err := configureWebPush(app, cipher); err != nil {
			return err
		}
	}
	notificationMailEnabled := notificationOutbox != "" || notificationProvider != ""
	if notificationMailEnabled {
		closeOutbox, err := configureNotificationMail(app, *address, notificationOutbox, notificationProvider)
		if err != nil {
			return err
		}
		if closeOutbox != nil {
			defer func() { runErr = errors.Join(runErr, closeOutbox()) }()
		}
	}
	if *workflow != "" && (!schemaOnly || *webhooks) {
		var setting func(string) string
		if *webhooks {
			setting = os.Getenv
		}
		app, err = app.WithWorkflowPath(startup, *workflow, setting)
		if err != nil {
			return err
		}
	}
	initialSummary := os.Getenv("DB3_NOTES_WORKSPACE_SUMMARY") == "1"
	// The app manager owns optional feature schemas. The host migration can
	// adopt a legacy opt-in during first setup, but cannot expand an installed app.
	app, err = app.WithTableRelease(tableRelease)
	if err != nil {
		return err
	}
	sets := app.MigrationSets()
	if *plan {
		report, err := migrations.Preview(startup, pool, sets...)
		if err != nil {
			if exactSchemaCheck && errors.Is(err, migrations.ErrSchema) {
				failure := struct {
					Matches    bool   `json:"matches"`
					Compatible bool   `json:"compatible"`
					Diagnostic string `json:"diagnostic"`
				}{Diagnostic: err.Error()}
				return errors.Join(err, json.NewEncoder(os.Stdout).Encode(failure))
			}
			return err
		}
		if err := json.NewEncoder(os.Stdout).Encode(report); err != nil {
			return err
		}
		if exactSchemaCheck && !report.Matches {
			return errors.New("committed migrations and the database differ")
		}
		return nil
	}
	if *migrate {
		policy := migrations.Policy{AllowContract: *allowContract || os.Getenv("DB3_ALLOW_CONTRACT") == "1"}
		var result migrations.BaselineResult
		if *baselineMatching {
			baseline, err := app.MigrationBaseline()
			if err != nil {
				return err
			}
			result, err = migrations.ApplyWithBaseline(startup, pool, policy, baseline, sets...)
			if err != nil {
				return err
			}
		} else if _, err := migrations.Apply(startup, pool, policy, sets...); err != nil {
			return err
		}
		if initialSummary {
			if err := manager.InstallInitial(startup, notes.SummaryAppID, policy); err != nil {
				return err
			}
		}
		if err := app.WriteFieldSettings(startup); err != nil {
			return fmt.Errorf("publish Notes field settings: %w", err)
		}
		if *baselineMatching {
			return json.NewEncoder(os.Stdout).Encode(map[string][]string{
				"applied": migrationIDs(result.Applied), "baselined": migrationIDs(result.Baselined),
			})
		}
		fmt.Println("Schema ready")
		return nil
	}
	if err := migrations.Check(startup, pool, sets...); err != nil {
		return fmt.Errorf("Go Notes schema check failed: %w", err)
	}
	if *check {
		if err := manager.Check(startup); err != nil {
			return err
		}
		fmt.Println("Schema ready")
		return nil
	}
	app, err = app.WithWorkspacePlugins(runtime)
	if err != nil {
		return err
	}
	app = app.WithBrowserClients(runtime)
	summary := notes.RunningWorkspaceSummary(runtime)
	if summary != nil {
		app = app.WithWorkspaceSummary(summary)
	}
	if *notificationOnce {
		_, err := app.WorkNotification(startup)
		return err
	}
	if *recoveryOnce {
		processed, err := app.WorkRecoveryJob(startup)
		if processed {
			return nil // The worker committed this attempt's outcome and any retry deadline.
		}
		return err
	}
	if *summaryOnce {
		if summary == nil {
			return errors.New("install or enable the workspace-summary app before running the Notes summary")
		}
		return summary.WorkOnce(startup, os.Stdout)
	}
	agentAttentionEnabled := os.Getenv("DB3_NOTES_AGENT_ATTENTION") == "1"
	// Image handoffs use the same attachment storage as the serving roles.
	if (agentRun == nil && handoff == nil) || handoffImage != "" {
		attachmentLimit, err := notes.AttachmentByteLimit(settings)
		if err != nil {
			return err
		}
		app, err = app.WithAttachmentByteLimit(attachmentLimit)
		if err != nil {
			return err
		}
		disks, closeDisks, err := attachmentDisks(drivers.S3, attachmentLimit)
		if err != nil {
			return err
		}
		defer func() { runErr = errors.Join(runErr, closeDisks()) }()
		app, err = app.WithAttachmentDisks(disks)
		if err != nil {
			return err
		}
	}
	if agentRun != nil || handoff != nil {
		if agentAttentionEnabled {
			app.EnableAgentAttention()
		}
		cancel()
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if agentRun != nil {
			return agentRun.run(ctx, app)
		}
		if handoffPreview {
			preview, err := app.PreviewNoteHandoffWithImage(ctx, handoff[0], handoff[1], handoffImage)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(preview)
		}
		result, err := app.NoteHandoffWithImage(ctx, handoff[0], handoff[1], handoff[2], handoffImage)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	if *role != "worker" {
		directory := strings.TrimSpace(os.Getenv("DB3_NOTES_UPLOAD_DIRECTORY"))
		if directory == "" {
			directory = filepath.Join(os.TempDir(), "db3-notes-uploads")
		}
		uploads, err := media.OpenResumableUploads(directory, 0)
		if err != nil {
			return err
		}
		defer func() { runErr = errors.Join(runErr, uploads.Close()) }()
		app = app.WithResumableUploads(uploads)
	}
	app, err = app.WithAttachmentImageCache(media.ImageVariantOptions{
		CacheDisk:   strings.TrimSpace(os.Getenv("DB3_NOTES_IMAGE_CACHE_DISK")),
		CachePrefix: strings.TrimSpace(os.Getenv("DB3_NOTES_IMAGE_CACHE_PREFIX")),
	})
	if err != nil {
		return err
	}
	relayToken := strings.TrimSpace(os.Getenv("DB3_NOTES_REALTIME_TOKEN"))
	relayURL := strings.TrimSpace(os.Getenv("DB3_NOTES_REALTIME_URL"))
	// A finite worker can share the web role's environment and settle local work without a relay target.
	localCheck := queueWorker != nil && queueWorker.Once && relayURL == ""
	if (relayToken != "" || relayURL != "") && !localCheck {
		if *role == "worker" && relayURL == "" {
			return errors.New("the Notes worker relay requires DB3_NOTES_REALTIME_URL")
		}
		if *role == "worker" {
			app, err = app.WithRealtimeRelay(relayToken, relayURL)
		} else {
			app, err = app.WithWebRealtimeRelay(relayToken, relayURL)
		}
		if err != nil {
			return err
		}
	}
	if machineGrantFile := strings.TrimSpace(os.Getenv("DB3_NOTES_MACHINE_GRANT_FILE")); *role != "worker" && machineGrantFile != "" {
		app, err = app.WithMachineSocket(machineGrantFile)
		if err != nil {
			return err
		}
	}
	if agentAttentionEnabled {
		app.EnableAgentAttention()
	}
	if queueWorker != nil {
		return runNotesWorker(startup, runtime, app, drivers.RedisPreview, *queueWorker)
	}
	previews, previewWorkers, err := openPreviewQueue(startup, drivers.RedisPreview)
	if err != nil {
		return err
	}
	if previews != nil {
		defer func() { runErr = errors.Join(runErr, previews.Close()) }()
		app = app.WithPreviewQueue(previews)
	}
	var handler http.Handler
	if *role != "worker" {
		if err := app.ConfigureWorkflowDesigner(startup, os.Getenv("APP_ADMIN_USER_ID"), os.Getenv("APP_ADMIN_EMAIL")); err != nil {
			return err
		}
		handler = runtime.Handler(app.Handler())
	}
	if *role == "web" && os.Getenv("APPS_MANAGE_ONLINE") == "true" {
		policy, err := app.OnlineApps(startup, os.Getenv("APP_ADMIN_USER_ID"), os.Getenv("APP_ADMIN_EMAIL"))
		if err != nil {
			return err
		}
		initial, err := policy.Generation(runtime)
		if err != nil {
			return err
		}
		host, err := apps.NewManagedHost(initial, func(ctx context.Context) (apps.Generation[http.Handler], error) {
			next, err := manager.StartRuntime(ctx)
			if err != nil {
				return apps.Generation[http.Handler]{}, err
			}
			generation, err := policy.Generation(next)
			if err != nil {
				return generation, errors.Join(err, closeRuntime(next))
			}
			return generation, nil
		}, 30*time.Second)
		if err != nil {
			return err
		}
		managedRuntime = true
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
			defer cancel()
			runErr = errors.Join(runErr, host.Close(ctx))
		}()
		handler = policy.Handler(host)
	}
	if handler != nil {
		log, err := logging.Open(notesLogging())
		if err != nil {
			return err
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			runErr = errors.Join(runErr, log.Close(ctx))
		}()
		environment := os.Getenv("NODE_ENV")
		if os.Getenv("DB3_NOTES_HTTP_ERROR_BOUNDARY") == "1" {
			handler = server.WithHTTPErrorBoundary(handler, server.HTTPErrorOptions{
				Environment: environment,
				Logger:      log.Logger(),
			})
		}
		handler = server.WithRequestLogging(handler, log.Logger(), server.RequestLogOptions{
			Environment:            environment,
			RequestBodies:          true,
			LogHiddenRequestBodies: strings.EqualFold(strings.TrimSpace(environment), "production"),
			Exclude:                privateLogExchange,
		})
	}
	cancel()
	quit, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var workers []func(context.Context) error
	if *role != "web" {
		if pools := strings.TrimSpace(os.Getenv("DB3_NOTES_WORKER_POOLS")); pools != "" {
			if queueDriver() != "database" {
				return errors.New("embedded Notes worker pools require the database queue")
			}
			command, err := parseNotesWorker([]string{"--pool=" + pools})
			if err != nil {
				return err
			}
			workers = append(workers, func(ctx context.Context) error {
				return app.WorkSQL(ctx, command, workflowEnvironment(), os.Stdout)
			})
		} else {
			if queueDriver() == "database" {
				feature, err := app.FeatureWorker(workflowEnvironment(), os.Stdout)
				if err != nil {
					return err
				}
				if feature != nil {
					workers = append(workers, feature)
				}
			}
			if summary != nil {
				workers = append(workers, func(ctx context.Context) error {
					if agent != nil {
						// The assistant control socket also delivers the summary's wakeups.
						return summary.Work(ctx, os.Stdout)
					}
					return app.RunWorkspaceSummary(ctx, summary, os.Stdout)
				})
			}
			if *webhooks {
				workers = append(workers, func(ctx context.Context) error { return app.RunWorkflowWorker(ctx, workflowEnvironment()) })
			}
			if agent != nil {
				workers = append(workers, app.RunAIWorker)
			}
			if recoveryEnabled {
				workers = append(workers, app.RunRecoveryWorker)
			}
			if notificationMailEnabled || pushEnabled {
				workers = append(workers, app.RunNotificationWorker)
			}
		}
	}
	if *role != "web" && previewWorkers > 0 {
		workers = append(workers, func(ctx context.Context) error {
			return previews.Run(ctx, previewWorkers, app.RenderPreview, app.PublishPreviewReady)
		})
	}
	if *role == "worker" && len(workers) == 0 {
		return errors.New("the Notes worker role requires at least one configured queue")
	}
	var listener net.Listener
	if *role != "worker" {
		listener, err = net.Listen("tcp", *address)
		if err != nil {
			return err
		}
	}
	if *role == "web" && relayURL != "" && agent != nil {
		// The connection belongs to the process and survives changes to installed apps.
		controlDone := make(chan struct{})
		go func() {
			defer close(controlDone)
			app.RunWebRealtimeControl(quit)
		}()
		defer func() {
			stop()
			<-controlDone
		}()
	}
	workerErrors := make(chan error, len(workers))
	for _, runWorker := range workers {
		go func() {
			release, err := runtime.Enter()
			if err != nil {
				workerErrors <- err
				stop()
				return
			}
			defer release()
			workerErrors <- runWorker(quit)
			stop()
		}()
	}
	var serveErr error
	if listener != nil {
		fmt.Printf("db3 Go Notes ready at %s\n", *origin)
		serveErr = server.Serve(quit, listener, handler, server.Options{})
	} else {
		fmt.Println("db3 Go Notes worker ready")
		<-quit.Done()
	}
	stop()
	for range workers {
		serveErr = errors.Join(serveErr, <-workerErrors)
	}
	return serveErr
}

// privateLogExchange excludes routes carrying private keys, factors, files or provider events.
func privateLogExchange(request *http.Request) bool {
	path := request.URL.Path
	return strings.HasPrefix(path, "/api/account/two-factor/") ||
		strings.HasPrefix(path, "/api/account/passkeys") ||
		strings.HasPrefix(path, "/api/login/passkey") ||
		strings.HasPrefix(path, "/api/account/merge") ||
		path == "/api/push/devices" ||
		path == "/api/notes/billing/webhook" ||
		strings.HasPrefix(path, "/_internal/") ||
		strings.HasPrefix(path, "/api/notes/") && strings.Contains(path, "/attachments") ||
		strings.HasPrefix(path, "/api/note-workspaces/") &&
			(strings.Contains(path, "/files") || strings.Contains(path, "/memo-assistant/") ||
				strings.HasSuffix(path, "/integration") || strings.HasSuffix(path, "/integration/send-memo") ||
				strings.HasSuffix(path, "/memo") || path == "/api/note-workspaces/mcp") ||
		strings.HasPrefix(path, "/api/apps/workspace_notes/") &&
			(strings.HasSuffix(path, "/memo") || strings.HasSuffix(path, "/files") || strings.Contains(path, "/files/") ||
				strings.Contains(path, "/storage/"))
}

// migrationIDs projects the scoped native ledger receipts into the shared console format.
func migrationIDs(steps []migrations.Step) []string {
	ids := make([]string, 0, len(steps))
	for _, step := range steps {
		ids = append(ids, step.ID)
	}
	return ids
}

// workflowEnvironment supplies the app-owned graph with its process settings.
func workflowEnvironment() map[string]string {
	values := make(map[string]string)
	for _, entry := range os.Environ() {
		if name, value, found := strings.Cut(entry, "="); found {
			values[name] = value
		}
	}
	return values
}
