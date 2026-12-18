package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/db3ai/framework-go/db"
)

// notesWebhookFixture describes the shared HTTP cases for the three editions.
type notesWebhookFixture struct {
	Definition Definition
	Settings   map[string]string
	Deliveries []testDelivery
	Race       testDelivery
}

// testDelivery preserves the raw request for input canonicalization tests.
type testDelivery struct {
	Name, Flow, Trigger, Authorization, Body, Output, Repeats string
	Key                                                       *string
	Status                                                    int
}

// verifyWebhooks exercises the native HTTP service, transactional admission and queue.
func verifyWebhooks(t *testing.T, pool *sql.DB, compiler *Compiler) {
	t.Helper()
	ctx := t.Context()
	jsonFile, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "notes-webhooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture notesWebhookFixture
	if err := json.Unmarshal(jsonFile, &fixture); err != nil {
		t.Fatal(err)
	}
	definition := fixture.Definition
	// A fresh flow identity keeps receipts isolated across repeat test suites.
	definition.ID, err = db.NewID()
	if err != nil {
		t.Fatal(err)
	}
	worker, err := NewDurable(pool, compiler, DurableOptions{
		Queue: "flow-webhooks",
		ResolveFlow: func(_ context.Context, name string) (Definition, error) {
			if name == definition.Name || name == definition.ID {
				return definition, nil
			}
			return Definition{}, errors.New("unknown test definition")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("POST "+WebhookPrefix+"/{flow}/{trigger}", worker.WebhookHandler(func(name string) string {
		return fixture.Settings[name]
	}))
	type acceptedRun struct{ id, output string }
	accepted := map[string]acceptedRun{}
	for _, delivery := range fixture.Deliveries {
		t.Run(delivery.Name, func(t *testing.T) {
			if delivery.Flow == fixture.Definition.ID {
				delivery.Flow = definition.ID
			}
			response := sendNotesWebhook(mux, definition.Name, delivery)
			expectWebhookStatus(t, response, delivery.Status)
			if delivery.Status != http.StatusAccepted {
				return
			}
			result := readWebhookResult(t, response)
			if delivery.Repeats != "" {
				if !result.Duplicate || result.RunID != accepted[delivery.Repeats].id {
					t.Fatalf("retry resolved to %+v, want %s", result, accepted[delivery.Repeats].id)
				}
			} else {
				if result.Duplicate {
					t.Fatalf("first delivery was marked as a duplicate: %+v", result)
				}
				accepted[delivery.Name] = acceptedRun{result.RunID, delivery.Output}
			}
		})
	}
	var active sync.WaitGroup
	var racing [6]*httptest.ResponseRecorder
	for index := range racing {
		active.Go(func() { racing[index] = sendNotesWebhook(mux, definition.Name, fixture.Race) })
	}
	active.Wait()
	var id string
	var newDeliveries int
	for _, response := range racing {
		expectWebhookStatus(t, response, fixture.Race.Status)
		result := readWebhookResult(t, response)
		if !result.Duplicate {
			newDeliveries++
		}
		if id == "" {
			id = result.RunID
		}
		if result.RunID != id {
			t.Fatalf("concurrent requests received two run IDs: %v and %v", result.RunID, id)
		}
	}
	if newDeliveries != 1 {
		t.Fatalf("concurrent deliveries inserted %d runs", newDeliveries)
	}
	accepted[fixture.Race.Name] = acceptedRun{id, fixture.Race.Output}
	var count int
	if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM db3_go_flow_runs WHERE flow_id=?", definition.ID).Scan(&count); err != nil || count != len(accepted) {
		t.Fatalf("stored %d runs, wanted %d (%v)", count, len(accepted), err)
	}
	drainSteps(t, worker)
	for _, expected := range accepted {
		run, err := worker.Read(ctx, expected.id)
		if err != nil || run.Status != "completed" || run.Output["saved"] != expected.output {
			t.Fatalf("unexpected delivered outcome %+v (%v)", run, err)
		}
	}
}

// sendNotesWebhook dispatches the fixture's exact JSON through the real mux.
func sendNotesWebhook(mux *http.ServeMux, flow string, delivery testDelivery) *httptest.ResponseRecorder {
	if delivery.Flow != "" {
		flow = delivery.Flow
	}
	trigger := delivery.Trigger
	if trigger == "" {
		trigger = "incoming"
	}
	request := httptest.NewRequest(http.MethodPost, WebhookPrefix+"/"+flow+"/"+trigger, strings.NewReader(delivery.Body))
	request.Header.Set("Content-Type", "application/json")
	if delivery.Authorization != "" {
		request.Header.Set("Authorization", delivery.Authorization)
	}
	if delivery.Key != nil {
		request.Header.Set("Idempotency-Key", *delivery.Key)
	}
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	return response
}

// expectWebhookStatus records a useful failure without decoding an error as a run.
func expectWebhookStatus(t *testing.T, response *httptest.ResponseRecorder, expected int) {
	t.Helper()
	if response.Code != expected {
		t.Fatalf("HTTP %d, want %d: %s", response.Code, expected, response.Body.String())
	}
}

// readWebhookResult requires the shared accepted response and a valid run identity.
func readWebhookResult(t *testing.T, response *httptest.ResponseRecorder) WebhookResult {
	t.Helper()
	var result struct {
		WebhookResult
		Status string
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil || result.Status != "accepted" || !db.ValidID(result.RunID) {
		t.Fatalf("invalid acceptance: %s (%v)", response.Body.String(), err)
	}
	return result.WebhookResult
}
