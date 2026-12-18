package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	redigo "github.com/gomodule/redigo/redis"
)

type contractFixture struct {
	Version           int
	Queue             string
	LegacyAttempts    int
	Payload           Envelope
	Result            json.RawMessage
	NativeFailure     string
	TypeScriptFailure string
	Replay            struct {
		Queue              string
		MaxTries           int
		DelaySeconds       int
		RetryWindowSeconds int64
		FirstAttempt       int
	}
}

// TestTypeScriptInteroperability exercises new and previously stored queue rows in both directions.
func TestTypeScriptInteroperability(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	endpoint := fixtureEndpoint(t)
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Fatal("set DB3_CONTRACTS_DIR to the shared fixtures directory")
	}
	fixture := readFixture(t, root)
	prefix := "db3_queue_test_" + queueUUID()
	driver := openFixture(t, endpoint, prefix)
	runPeer := func(args ...string) []byte {
		command := exec.CommandContext(ctx, "node", append([]string{"--import", "tsx", filepath.Join(root, "redis-queue-peer.ts")}, args...)...)
		command.Dir = filepath.Dir(root)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("TypeScript queue peer: %v\n%s", err, output)
		}
		return output
	}
	var ids struct{ Seeded, Legacy string }
	if err := json.Unmarshal(runPeer("seed", prefix), &ids); err != nil {
		t.Fatal(err)
	}
	owned, err := driver.HasPendingJobs(ctx, "notes.audit", nil)
	assertTransition(t, owned, err, true)
	excluded, err := driver.HasPendingJobs(ctx, "notes.audit", []string{"notes.audit"})
	assertTransition(t, excluded, err, false)
	first := claimFixture(t, ctx, driver, fixture.Queue, 10*time.Second)
	if first.ID != ids.Seeded || first.Attempts != 1 {
		t.Fatalf("unexpected TypeScript delivery %s, attempt %d", first.ID, first.Attempts)
	}
	assertEnvelope(t, first.Payload, fixture.Payload)
	deferred, err := driver.Defer(ctx, *first, 0)
	assertTransition(t, deferred, err, true)
	second := claimFixture(t, ctx, driver, fixture.Queue, 10*time.Second)
	// The already-due legacy reservation enters the ready list before this deferred entry.
	if second.ID != ids.Legacy || second.Attempts != fixture.LegacyAttempts+1 {
		t.Fatalf("legacy reservation %s came back at attempt %d", second.ID, second.Attempts)
	}
	assertEnvelope(t, second.Payload, fixture.Payload)
	failed, err := driver.Fail(ctx, *second, fixture.NativeFailure)
	assertTransition(t, failed, err, true)
	returned := claimFixture(t, ctx, driver, fixture.Queue, 10*time.Second)
	if returned.ID != first.ID || returned.Attempts != first.Attempts {
		t.Fatal("deferral changed the job or charged an attempt")
	}
	assertEnvelope(t, returned.Payload, fixture.Payload)
	oldCompletion, err := driver.Complete(ctx, *first)
	assertTransition(t, oldCompletion, err, false)
	oldRenewal, err := driver.Renew(ctx, *first, 10*time.Second)
	assertTransition(t, oldRenewal, err, false)
	completed, err := driver.Complete(ctx, *returned)
	assertTransition(t, completed, err, true)
	id, err := driver.Push(ctx, fixture.Queue, fixture.Payload, 0, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := driver.RetryFailed(ctx, id, RetryOptions{}); !errors.Is(err, ErrFailedJobNotFound) {
		t.Fatalf("an unfailed delivery was eligible for replay: %v", err)
	}
	runPeer("consume", prefix, id, second.ID)
	failure, err := driver.FailedJob(ctx, id)
	if err != nil || failure == nil || failure.Exception != fixture.TypeScriptFailure {
		t.Fatalf("TypeScript failure was not visible: %+v, %v", failure, err)
	}
	assertEnvelope(t, failure.Payload, fixture.Payload)
	options := RetryOptions{
		Queue:    fixture.Replay.Queue,
		MaxTries: fixture.Replay.MaxTries,
		Delay:    time.Duration(fixture.Replay.DelaySeconds) * time.Second,
		RetryFor: time.Duration(fixture.Replay.RetryWindowSeconds) * time.Second,
	}
	started := time.Now().Unix()
	delayed, err := driver.RetryFailed(ctx, id, options)
	if err != nil {
		t.Fatal(err)
	}
	if future, err := driver.Claim(ctx, options.Queue, 10*time.Second); err != nil || future != nil {
		t.Fatalf("a delayed replay was already claimable: %+v, %v", future, err)
	}
	pending, err := driver.Inspect(ctx, delayed)
	if err != nil || pending == nil || pending.Status != "queued" || pending.Payload.UUID == failure.Payload.UUID || pending.Payload.RetryUntil == nil {
		t.Fatalf("invalid delayed replay receipt: %+v, %v", pending, err)
	}
	earliest := float64(started + fixture.Replay.RetryWindowSeconds)
	latest := float64(time.Now().Unix() + fixture.Replay.RetryWindowSeconds)
	if deadline := *pending.Payload.RetryUntil; deadline < earliest || deadline > latest {
		t.Fatalf("replay retry deadline did not use the fresh window: %v", deadline)
	}
	options.Delay = 0
	options.RetryFor = 0
	replacement, err := driver.RetryFailed(ctx, id, options)
	if err != nil {
		t.Fatal(err)
	}
	if replacement == delayed || replacement == id {
		t.Fatalf("reused a Redis delivery ID: %s", replacement)
	}
	runPeer("consume-replay", prefix, replacement, id)
	kept, err := driver.FailedJob(ctx, id)
	if err != nil || !reflect.DeepEqual(kept, failure) {
		t.Fatalf("replay changed the original failure: %+v, %v", kept, err)
	}
	removed, err := driver.Cancel(ctx, delayed)
	assertTransition(t, removed, err, true)
	if empty, err := driver.QueueNames(ctx); err != nil || len(empty) != 0 {
		t.Fatalf("settled queues leaked indices: %v, %v", empty, err)
	}
}

// TestQueuePeer opens a Go producer and inspector in the namespace owned by the cross-process fixture.
func TestQueuePeer(t *testing.T) {
	prefix := os.Getenv("DB3_QUEUE_PEER_PREFIX")
	if prefix == "" {
		t.Skip("invoked by the cross-edition Redis queue fixture")
	}
	if !strings.HasPrefix(prefix, "db3_queue_test_") {
		t.Fatal("use the fixture's disposable namespace")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	fixture := readFixture(t, os.Getenv("DB3_CONTRACTS_DIR"))
	driver, err := Open(ctx, Options{URL: fixtureEndpoint(t), Prefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := driver.Close(); err != nil {
			t.Error(err)
		}
	}()
	if id := os.Getenv("DB3_QUEUE_PEER_ID"); id != "" {
		if failedID := os.Getenv("DB3_QUEUE_PEER_REPLAY_OF"); failedID != "" {
			failure, err := driver.FailedJob(ctx, failedID)
			if err != nil || failure == nil {
				t.Fatalf("peer failure was not retained: %+v, %v", failure, err)
			}
			replacement := claimFixture(t, ctx, driver, fixture.Replay.Queue, 10*time.Second)
			if replacement.ID != id || replacement.Attempts != fixture.Replay.FirstAttempt || replacement.Payload.UUID == failure.Payload.UUID {
				t.Fatalf("peer replay did not begin a new delivery: %s, attempt %d", replacement.ID, replacement.Attempts)
			}
			expected := failure.Payload
			expected.UUID = replacement.Payload.UUID
			expected.RetryUntil = nil
			expected.MaxTries = fixture.Replay.MaxTries
			expected.RetryOf, err = json.Marshal(RetryReference{FailedJobID: failedID, JobUUID: failure.Payload.UUID})
			if err != nil {
				t.Fatal(err)
			}
			assertEnvelope(t, replacement.Payload, expected)
			completed, err := driver.CompleteWithResult(ctx, *replacement, fixture.Result, time.Minute)
			assertTransition(t, completed, err, true)
			return
		}
		if os.Getenv("DB3_QUEUE_PEER_RESULT") == "1" {
			receipt, err := driver.Inspect(ctx, id)
			if err != nil || receipt == nil || receipt.Status != "succeeded" {
				t.Fatalf("peer result was not visible: %+v, %v", receipt, err)
			}
			assertEnvelope(t, receipt.Payload, fixture.Payload)
			var got, want any
			if json.Unmarshal(receipt.Result, &got) != nil || json.Unmarshal(fixture.Result, &want) != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("peer result %s does not match %s", receipt.Result, fixture.Result)
			}
			return
		}
		failure, err := driver.FailedJob(ctx, id)
		if err != nil || failure == nil || failure.Exception != fixture.NativeFailure {
			t.Fatalf("peer failure was not visible: %+v, %v", failure, err)
		}
		assertEnvelope(t, failure.Payload, fixture.Payload)
		return
	}
	id, err := driver.Push(ctx, fixture.Queue, fixture.Payload, 0, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	fmt.Println("db3-redis-fixture-id=" + id)
}

// TestStreamWakeAndLeaseExpiry proves shipping waits use a real isolated Redis socket.
func TestStreamWakeAndLeaseExpiry(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	endpoint := fixtureEndpoint(t)
	prefix := "db3_queue_test_" + queueUUID()
	worker := openFixture(t, endpoint, prefix)
	producer := openFixture(t, endpoint, prefix)
	selection := Selection{All: true, Exclude: []string{"maintenance"}}
	excluded, err := producer.Push(ctx, "maintenance", Envelope{Job: "notes.organize"}, 0, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan error, 1)
	go func() { ready <- worker.WaitForWork(ctx, selection, 0) }()
	waitForBlockedReader(t, ctx, producer, ready)
	firstID, err := producer.Push(ctx, "notes", Envelope{Job: "notes.preview", Data: json.RawMessage(`{"tags":[]}`)}, 0, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ready:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	first := claimFixture(t, ctx, worker, "notes", 90*time.Millisecond)
	if firstID != first.ID {
		t.Fatalf("claimed %s, expected %s", first.ID, firstID)
	}
	if err := worker.WaitForWork(ctx, selection, 0); err != nil {
		t.Fatal(err)
	}
	oldCompletion, err := producer.CompleteWithResult(ctx, *first, json.RawMessage(`{"stale":true}`), time.Minute)
	assertTransition(t, oldCompletion, err, false)
	if pending, err := producer.Inspect(ctx, firstID); err != nil || pending == nil || pending.Status != "queued" || pending.Result != nil {
		t.Fatalf("an expired attempt changed the pending status: %+v, %v", pending, err)
	}
	second := claimFixture(t, ctx, producer, "notes", 10*time.Second)
	if second.ID != first.ID || second.Attempts != 2 {
		t.Fatalf("expired job was not reclaimed: %s attempt %d", second.ID, second.Attempts)
	}
	renewed, err := producer.Renew(ctx, *second, 10*time.Second)
	assertTransition(t, renewed, err, true)
	value := json.RawMessage(`{"excerpt":"résumé"}`)
	completed, err := producer.CompleteWithResult(ctx, *second, value, time.Minute)
	assertTransition(t, completed, err, true)
	if receipt, err := worker.Inspect(ctx, firstID); err != nil || receipt == nil || receipt.Status != "succeeded" ||
		!reflect.DeepEqual(receipt.Result, value) || receipt.Payload.Job != "notes.preview" {
		t.Fatalf("the current attempt did not publish the scoped receipt: %+v, %v", receipt, err)
	}
	ttl, err := redigo.Int64(producer.command(ctx, "PTTL", producer.key("result:"+firstID)))
	if err != nil || ttl <= 0 || ttl > time.Minute.Milliseconds() {
		t.Fatalf("receipt must expire in one minute: %d, %v", ttl, err)
	}
	cancelled, err := producer.Cancel(ctx, excluded)
	assertTransition(t, cancelled, err, true)
	go func() { ready <- worker.WaitForWork(ctx, selection, 0) }()
	waitForBlockedReader(t, ctx, producer, ready)
	if err := worker.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ready:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("closed wait reported %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// TestWorkerDrainsAtCapacity proves round-robin claims and draining without extra admissions.
func TestWorkerDrainsAtCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	driver := openFixture(t, fixtureEndpoint(t), "db3_queue_test_"+queueUUID())
	started := make(chan string, 3)
	release, finishHandlers := context.WithCancel(context.Background())
	defer finishHandlers()
	worker, err := NewWorker(driver, WorkerOptions{
		Selection: Selection{Names: []string{"notes", "background"}}, Concurrency: 2, AttemptTimeout: 3 * time.Second, MaxJobsPerTick: 1,
	}, map[string]Handler{
		// Waits for the test to release all admitted work without changing worker cancellation.
		"notes.preview": func(ctx context.Context, job Job) (Result, error) {
			started <- job.ID
			select {
			case <-release.Done():
				return Result{Value: json.RawMessage(`{"ok":true}`), TTL: time.Minute}, nil
			case <-ctx.Done():
				return Result{}, ctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, name := range []string{"notes", "notes", "background"} {
		id, err := driver.Push(ctx, name, Envelope{Job: "notes.preview"}, 0, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	stop, stopAdmissions := context.WithCancel(ctx)
	defer stopAdmissions()
	done := make(chan struct{})
	var workerErr error
	go func() {
		defer close(done)
		workerErr = worker.Run(stop)
	}()
	t.Cleanup(func() {
		stopAdmissions()
		finishHandlers()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("test worker did not finish during cleanup")
		}
	})
	admitted := map[string]bool{}
	for range 2 {
		select {
		case id := <-started:
			admitted[id] = true
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if !admitted[ids[0]] || !admitted[ids[2]] {
		t.Fatalf("worker did not admit one job from each queue: %v", admitted)
	}
	stopAdmissions()
	finishHandlers()
	select {
	case <-done:
		if workerErr != nil {
			t.Fatal(workerErr)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, id := range []string{ids[0], ids[2]} {
		receipt, err := driver.Inspect(ctx, id)
		if err != nil || receipt == nil || receipt.Status != "succeeded" {
			t.Fatalf("shutdown discarded an admitted job %s: %+v, %v", id, receipt, err)
		}
	}
	if third := claimFixture(t, ctx, driver, "notes", time.Second); third.ID != ids[1] || third.Attempts != 1 {
		t.Fatal("shutdown admitted extra work")
	}
}

// fixtureEndpoint requires a disposable loopback socket before any tests mutate queue state.
func fixtureEndpoint(t *testing.T) string {
	t.Helper()
	value := os.Getenv("DB3_TEST_REDIS_URL")
	if value == "" {
		t.Skip("set DB3_TEST_REDIS_URL to a disposable local Valkey or Redis service")
	}
	endpoint, err := url.Parse(value)
	if err != nil || endpoint.Scheme != "redis" || (endpoint.Hostname() != "127.0.0.1" && endpoint.Hostname() != "::1" && endpoint.Hostname() != "localhost") {
		t.Fatal("use a disposable loopback Redis URL for queue fixtures")
	}
	return value
}

// readFixture loads the portable payload and expected terminal observations.
func readFixture(t *testing.T, root string) contractFixture {
	t.Helper()
	var fixture contractFixture
	content, err := os.ReadFile(filepath.Join(root, "fixtures", "redis-queue-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(content, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 1 {
		t.Fatalf("unexpected Redis queue fixture version %d", fixture.Version)
	}
	return fixture
}

// openFixture closes the driver and clears only keys owned by this test prefix.
func openFixture(t *testing.T, endpoint, prefix string) *Driver {
	t.Helper()
	driver, err := Open(t.Context(), Options{URL: endpoint, Prefix: prefix, MaximumCommands: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := driver.Close(); err != nil {
			t.Error(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		conn, err := redigo.DialURLContext(ctx, endpoint)
		if err != nil {
			t.Error("could not close the test queue namespace")
			return
		}
		defer conn.Close()
		keys, err := redigo.Strings(redigo.DoContext(conn, ctx, "KEYS", prefix+":*"))
		if err != nil {
			t.Error(err)
		}
		if len(keys) > 0 {
			if _, err := redigo.DoContext(conn, ctx, "UNLINK", redigo.Args{}.AddFlat(keys)...); err != nil {
				t.Error(err)
			}
		}
	})
	return driver
}

// claimFixture requires a real reservation so unexpected misses fail at their source.
func claimFixture(t *testing.T, ctx context.Context, driver *Driver, name string, duration time.Duration) *Job {
	t.Helper()
	job, err := driver.Claim(ctx, name, duration)
	if err != nil || job == nil {
		t.Fatalf("could not claim %s: %v", name, err)
	}
	return job
}

// assertTransition checks both the reservation result and the Redis transport outcome.
func assertTransition(t *testing.T, applied bool, err error, expected bool) {
	t.Helper()
	if err != nil || applied != expected {
		t.Fatalf("transition applied=%t, expected=%t, err=%v", applied, expected, err)
	}
}

// assertEnvelope compares the JSON representations of all portable job fields.
func assertEnvelope(t *testing.T, got, expected Envelope) {
	t.Helper()
	actual, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(expected)
	if err != nil {
		t.Fatal(err)
	}
	var actualValue, wantValue any
	if json.Unmarshal(actual, &actualValue) != nil || json.Unmarshal(want, &wantValue) != nil || !reflect.DeepEqual(actualValue, wantValue) {
		t.Fatalf("portable payload changed:\n%s\n%s", actual, want)
	}
}

// waitForBlockedReader observes the test server's blocked-client state before dispatch.
func waitForBlockedReader(t *testing.T, ctx context.Context, driver *Driver, returned <-chan error) {
	t.Helper()
	for {
		info, err := redigo.String(driver.command(ctx, "INFO", "clients"))
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(info, "\r\n") {
			count, _ := strconv.Atoi(strings.TrimPrefix(line, "blocked_clients:"))
			if count > 0 {
				return
			}
		}
		select {
		case err := <-returned:
			t.Fatalf("stream reader exited early: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
