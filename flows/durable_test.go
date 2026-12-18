package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/db3ai/framework-go/queue"
	"github.com/go-sql-driver/mysql"
)

// TestDurableFlowGraph runs the portable Notes cases through committed SQL
// steps and queue attempts, then checks concurrency and exhausted recovery.
func TestDurableFlowGraph(t *testing.T) {
	dsn := os.Getenv("DB3_TEST_DSN")
	if dsn == "" {
		t.Skip("set DB3_TEST_DSN to run durable flow tests")
	}
	connection, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(connection.DBName, "db3_go_test_") {
		t.Fatal("use a disposable db3_go_test_ database")
	}
	pool, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close() })
	fixture := readGraphFixture(t)
	blocks := noteBlocks(fixture.Blocks)
	compiler, err := NewCompiler(blocks...)
	if err != nil {
		t.Fatal(err)
	}
	var definition Definition
	if err := json.Unmarshal(fixture.Definition, &definition); err != nil {
		t.Fatal(err)
	}
	service, err := NewDurable(pool, compiler, DurableOptions{MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	store := NewFileDefinitionStore(t.TempDir())
	stored, err := store.Write(fixture.Definition, DefinitionWriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range fixture.Runs {
		t.Run(expected.Name, func(t *testing.T) {
			id, err := service.StartStored(t.Context(), stored, expected.Input)
			if err != nil {
				t.Fatal(err)
			}
			accepted, err := service.Read(t.Context(), id)
			if err != nil || accepted.Status != "queued" || accepted.Revision != stored.Revision {
				t.Fatalf("acceptance was not visible: %+v, %v", accepted, err)
			}
			// Resolve through a newly constructed worker rather than the accepting object.
			worker, err := NewDurable(pool, compiler, DurableOptions{MaxAttempts: 2})
			if err != nil {
				t.Fatal(err)
			}
			drainSteps(t, worker)
			run, err := worker.Read(t.Context(), id)
			if err != nil || run.Status != "completed" || !reflect.DeepEqual(run.Output, expected.Output) {
				t.Fatalf("durable outcome = %+v, want %+v; error %v", run, expected.Output, err)
			}
			verifyCapturedHistory(t, worker, id, stored, expected.Input, expected.Output["review"] != nil)
			var skipped []string
			for name, step := range run.Steps {
				if step.Status == "skipped" {
					skipped = append(skipped, name)
				}
			}
			slices.Sort(skipped)
			if !slices.Equal(skipped, expected.Skipped) {
				t.Errorf("skipped = %v, want %v", skipped, expected.Skipped)
			}
			if expected.Output["review"] != nil {
				failure := run.Steps["summarise"]
				if failure.Status != "failed" || failure.Exit != ErrorExit || failure.Attempt != 2 {
					t.Errorf("retry did not exhaust before routing: %+v", failure)
				}
			}
		})
	}
	t.Run("join waits for both live branches", func(t *testing.T) {
		verifyDurableJoin(t, pool, definition, blocks)
	})
	t.Run("expired final attempt routes the error exit", func(t *testing.T) {
		verifyExhaustedRecovery(t, pool, compiler, definition)
	})
	t.Run("original and latest replay retain lineage", func(t *testing.T) {
		verifyReplay(t, service, store, stored, definition, fixture.Replay)
	})
	t.Run("awaited and detached child flows follow the shared contract", func(t *testing.T) {
		verifyChildFlows(t, pool, compiler)
	})
	t.Run("webhook deliveries follow the shared HTTP and queue contract", func(t *testing.T) {
		verifyWebhooks(t, pool, compiler)
	})
	t.Run("hosted forms follow the shared HTTP and queue contract", func(t *testing.T) {
		verifyHostedForms(t, pool, compiler)
	})
	t.Run("schedules follow the shared calendar and delayed queue contract", func(t *testing.T) {
		verifyScheduledFlows(t, pool, compiler)
	})
}

// verifyCapturedHistory matches committed event order, step links and durable page queries.
func verifyCapturedHistory(t *testing.T, service *Durable, id string, source StoredDefinition, input Values, retries bool) {
	t.Helper()
	details, err := service.RunDetails(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	if details.Run.DefinitionRevision != source.Revision || string(details.Run.DefinitionSnapshot) != string(source.Definition) ||
		details.Run.Status != "completed" || details.Run.StartedAt == nil || details.Run.CompletedAt == nil {
		t.Fatalf("invalid captured run: %+v", details.Run)
	}
	steps := make(map[string]StepRunRecord, len(details.Steps))
	for index, step := range details.Steps {
		if step.Sequence != index || step.Run != id {
			t.Fatalf("invalid ordered step: %+v", step)
		}
		steps[step.ID] = step
		if step.BlockID == "normalise" && (step.Input["body"] != input["body"] || step.QueueJobID == nil || step.CompletedAt == nil) {
			t.Fatalf("missing captured step attempt: %+v", step)
		}
	}
	if len(details.Events) < 5 || details.Events[0].Type != "run.created" || details.Events[len(details.Events)-1].Type != "run.completed" {
		t.Fatalf("invalid run timeline: %+v", details.Events)
	}
	var retryCount int
	for index, event := range details.Events {
		if event.Sequence != index || event.Run != id || event.StepRun != nil && steps[*event.StepRun].Run != id {
			t.Fatalf("invalid captured event: %+v", event)
		}
		if event.Type == "step.retrying" {
			retryCount++
		}
	}
	if (retryCount == 1) != retries {
		t.Fatalf("unexpected retry history: %d", retryCount)
	}
	page, err := service.FindRuns(t.Context(), source.Graph.ID, RunQuery{Search: strings.ToLower(id), Status: "completed", PerPage: 1})
	if err != nil || page.Total != 1 || len(page.Runs) != 1 || page.Runs[0].ID != id {
		t.Fatalf("could not page the completed run: %+v %v", page, err)
	}
}

// verifyReplay exercises the same original, latest and override cases as the
// independent runtimes. Each acceptance creates a new linked run.
func verifyReplay(t *testing.T, service *Durable, store FileDefinitionStore, original StoredDefinition, definition Definition, expected replayCase) {
	t.Helper()
	ctx := t.Context()
	firstID, err := service.StartStored(ctx, original, expected.Input)
	if err != nil {
		t.Fatal(err)
	}
	drainSteps(t, service)
	first, err := service.Read(ctx, firstID)
	if err != nil || first.Status != "completed" {
		t.Fatalf("could not read original source run: %+v %v", first, err)
	}
	definition.Steps = slices.Clone(definition.Steps)
	for index, step := range definition.Steps {
		if step.Name == "archive" {
			definition.Steps[index].Config = Values{"label": expected.Label}
		}
	}
	authored, err := json.MarshalIndent(definition, "", "\t")
	if err != nil {
		t.Fatal(err)
	}
	latest, err := store.Write(authored, DefinitionWriteOptions{ExpectedRevision: original.Revision})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		options ReplayOptions
		mode    string
		output  string
	}{
		{ReplayOptions{}, "original", expected.Original},
		{ReplayOptions{LatestStored: &latest}, "latest", expected.Latest},
		{ReplayOptions{Latest: &definition, Input: expected.Replacement}, "latest", expected.Replaced},
	} {
		id, err := service.Replay(ctx, firstID, test.options)
		if err != nil || id == firstID {
			t.Fatalf("could not accept replay: %s %v", id, err)
		}
		drainSteps(t, service)
		run, err := service.Read(ctx, id)
		if err != nil || run.Status != "completed" || run.Output["saved"] != test.output ||
			run.ReplayOf != firstID || run.ReplayDefinition != test.mode ||
			(run.Revision == first.Revision) != (test.mode == "original") {
			t.Fatalf("unexpected replay result: %+v %v", run, err)
		}
		details, err := service.RunDetails(ctx, id)
		if err != nil || len(details.Events) < 2 || details.Events[1].Type != "run.replayed" {
			t.Fatalf("missing replay event: %+v %v", details.Events, err)
		}
		if test.options.LatestStored != nil && details.Run.DefinitionRevision != latest.Revision {
			t.Fatalf("latest run used %s, want %s", details.Run.DefinitionRevision, latest.Revision)
		}
	}
}

// drainSteps executes the owned queue until no available delivery remains.
func drainSteps(t *testing.T, service *Durable) {
	t.Helper()
	for range 32 {
		processed, err := service.ProcessOne(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if !processed {
			return
		}
	}
	t.Fatal("workflow failed to settle in the bounded number of deliveries")
}

// verifyDurableJoin lets one branch finish with a second still working.
func verifyDurableJoin(t *testing.T, pool *sql.DB, definition Definition, original []Block) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	started := make(chan string, 2)
	releaseSummary, releaseIndex := make(chan struct{}), make(chan struct{})
	// gate holds a real block open after its worker's claim transaction has committed.
	gate := func(ctx context.Context, name string, release <-chan struct{}) error {
		started <- name
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	var joins atomic.Int32
	blocks := slices.Clone(original)
	for index, block := range blocks {
		run := block.Run
		switch block.Type {
		case "notes.summary":
			blocks[index].Run = func(ctx context.Context, input, config Values) (BlockResult, error) {
				if err := gate(ctx, "summary", releaseSummary); err != nil {
					return BlockResult{}, err
				}
				return run(ctx, input, config)
			}
		case "notes.record":
			blocks[index].Run = func(ctx context.Context, input, config Values) (BlockResult, error) {
				label := input["label"].(string)
				if label == "prepare index" {
					if err := gate(ctx, "index", releaseIndex); err != nil {
						return BlockResult{}, err
					}
				}
				if strings.HasPrefix(label, "stored ") {
					joins.Add(1)
				}
				return run(ctx, input, config)
			}
		}
	}
	definition.Steps = append(slices.Clone(definition.Steps), Step{Name: "index", Type: "notes.record", Config: Values{"label": "prepare index"}})
	definition.Edges = append(slices.Clone(definition.Edges), []string{"route.summary", "index"}, []string{"index", "archive"})
	compiler, err := NewCompiler(blocks...)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewDurable(pool, compiler, DurableOptions{Queue: "join-test"})
	if err != nil {
		t.Fatal(err)
	}
	id, err := service.Start(ctx, definition, Values{"visibility": "summary", "body": "check join"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if processed, err := service.ProcessOne(ctx, nil); err != nil || !processed {
			t.Fatalf("could not dispatch the two branches: %v", err)
		}
	}
	finished := make(chan error, 2)
	observed := make(map[string]bool, 2)
	for range 2 {
		workers.Go(func() {
			processed, failure := service.ProcessOne(ctx, nil)
			if !processed && failure == nil {
				failure = errors.New("expected a queued branch")
			}
			finished <- failure
		})
		// Wait until each claim is committed. A competing SKIP LOCKED read may briefly see no available row.
		select {
		case branch := <-started:
			if observed[branch] {
				t.Fatalf("branch %q started more than once", branch)
			}
			observed[branch] = true
		case err := <-finished:
			t.Fatalf("worker exited before its branch started: %v", err)
		case <-ctx.Done():
			t.Fatal("workflow branch did not start")
		}
	}
	close(releaseIndex)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	pending, err := service.Read(ctx, id)
	if err != nil || pending.Steps["index"].Status != "completed" || pending.Steps["archive"].Status != "pending" {
		t.Fatalf("join advanced before both branches settled: %+v %v", pending, err)
	}
	close(releaseSummary)
	if err := <-finished; err != nil {
		t.Fatal(err)
	}
	drainSteps(t, service)
	run, err := service.Read(ctx, id)
	if err != nil || joins.Load() != 1 || run.Status != "completed" {
		t.Fatalf("join did not run exactly once: %+v %v", run, err)
	}
}

// verifyExhaustedRecovery simulates a worker stopping after claiming its final
// attempt. The next worker must recover assignment and route the review branch.
func verifyExhaustedRecovery(t *testing.T, pool *sql.DB, compiler *Compiler, definition Definition) {
	t.Helper()
	ctx := t.Context()
	service, err := NewDurable(pool, compiler, DurableOptions{
		Queue: "expiry-test", MaxAttempts: 1, FailOnExpiredFinalAttempt: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	id, err := service.Start(ctx, definition, Values{"visibility": "summary", "body": "lease recovery"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if processed, err := service.ProcessOne(ctx, nil); err != nil || !processed {
			t.Fatalf("initial workflow steps did not run: %v", err)
		}
	}
	work, err := queue.New(pool)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := work.Claim(ctx, "expiry-test", time.Minute)
	if err != nil || lease == nil {
		t.Fatalf("summary did not have a pending delivery: %v", err)
	}
	job := stepJob{RunID: id, Step: "summarise"}
	if _, _, err := service.beginAttempt(ctx, *lease, job); err != nil {
		t.Fatal(err)
	}
	if err := service.logStep(ctx, job, *lease, LogInfo, "Summary started.", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, "UPDATE db3_go_jobs SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", lease.ID); err != nil {
		t.Fatal(err)
	}
	if err := service.logStep(ctx, job, *lease, LogWarning, "Expired worker.", nil); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("expired lease could append an event: %v", err)
	}
	drainSteps(t, service)
	run, err := service.Read(ctx, id)
	if err != nil || run.Status != "completed" || run.Steps["summarise"].Attempt != 1 ||
		run.Output["review"] != "review: The final attempt expired." {
		t.Fatalf("exhausted step did not drive recovery: %+v %v", run, err)
	}
	if err := work.Finish(ctx, *lease, true, 0); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("expired lease wrote a new result: %v", err)
	}
	history, err := service.RunDetails(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var logs []string
	for _, event := range history.Events {
		if event.Type == "step.log" {
			logs = append(logs, event.Message)
		}
	}
	if !slices.Equal(logs, []string{"Summary started."}) {
		t.Fatalf("unexpected durable log messages: %v", logs)
	}
}
