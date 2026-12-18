package flows

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

// childFlowFixture describes outcomes shared with the TypeScript and Rust workers.
type childFlowFixture struct {
	Definitions []Definition
	Invalid     struct {
		Definition Definition
		Issues     []string
	}
	Runs []struct {
		Flow   string
		Input  Values
		Status string
		Output Values
		Steps  map[string]struct {
			Status   string
			Exit     string
			Detached bool
			Child    *struct {
				Status string
				Output Values
			}
		}
	}
}

// verifyChildFlows exercises the committed waiting state and both forms of run lineage.
func verifyChildFlows(t *testing.T, pool *sql.DB, compiler *Compiler) {
	t.Helper()
	ctx := t.Context()
	source, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "notes-child-flows.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture childFlowFixture
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	catalogue := make(map[string]Definition, len(fixture.Definitions))
	for _, definition := range fixture.Definitions {
		catalogue[definition.Name] = definition
	}
	worker, err := NewDurable(pool, compiler, DurableOptions{
		Queue: "flow-calls", MaxAttempts: 2,
		ResolveFlow: func(_ context.Context, name string) (Definition, error) {
			definition, ok := catalogue[name]
			if !ok {
				return Definition{}, fmt.Errorf("no definition named %q", name)
			}
			return definition, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range fixture.Definitions {
		if err := worker.CheckDefinition(ctx, definition); err != nil {
			t.Fatalf("valid child calls were rejected: %v", err)
		}
	}
	var invalid *DefinitionError
	if err := worker.CheckDefinition(ctx, fixture.Invalid.Definition); !errors.As(err, &invalid) {
		t.Fatalf("expected source issues for invalid calls: %v", err)
	}
	issues := make([]string, 0, len(invalid.Issues))
	for _, issue := range invalid.Issues {
		issues = append(issues, issue.Path)
	}
	slices.Sort(issues)
	if !slices.Equal(issues, fixture.Invalid.Issues) {
		t.Fatalf("child input issues = %v, want %v", issues, fixture.Invalid.Issues)
	}
	for _, expected := range fixture.Runs {
		id, err := worker.Start(ctx, catalogue[expected.Flow], expected.Input)
		if err != nil {
			t.Fatal(err)
		}
		var detached string
		for name, step := range expected.Steps {
			if step.Detached {
				detached = name
			}
		}
		observeChildAdmission(t, worker, id, detached)
		drainSteps(t, worker)
		run, err := worker.Read(ctx, id)
		if err != nil || run.Status != expected.Status || !reflect.DeepEqual(run.Output, expected.Output) {
			t.Fatalf("%s: unexpected run %+v (%v)", expected.Flow, run, err)
		}
		for name, wanted := range expected.Steps {
			step := run.Steps[name]
			if step.Status != wanted.Status || step.Exit != wanted.Exit {
				t.Fatalf("%s/%s: unexpected step %+v", expected.Flow, name, step)
			}
			if wanted.Child == nil {
				continue
			}
			childID, parentID, parentStep := step.NestedRunID, id, name
			if wanted.Detached {
				childID, _ = step.Output["runId"].(string)
				parentID, parentStep = "", ""
			}
			child, err := worker.Read(ctx, childID)
			if err != nil || child.Status != wanted.Child.Status || !reflect.DeepEqual(child.Output, wanted.Child.Output) ||
				child.ParentRunID != parentID || child.ParentStep != parentStep {
				t.Fatalf("%s/%s: unexpected child %+v (%v)", expected.Flow, name, child, err)
			}
		}
	}
}

// observeChildAdmission checks the parent state before the leased worker
// consumes a child delivery. Jobs with the same due time can run in either order.
func observeChildAdmission(t *testing.T, worker *Durable, id, detached string) {
	t.Helper()
	ctx := t.Context()
	waited, detachedStarted := false, detached == ""
	for range 8 {
		if processed, err := worker.ProcessOne(ctx, nil); err != nil || !processed {
			t.Fatalf("call was not processed: %v", err)
		}
		run, err := worker.Read(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, step := range run.Steps {
			waited = waited || (step.Status == "waiting" && step.NestedRunID != "")
		}
		if step := run.Steps[detached]; !detachedStarted && step.Status == "completed" {
			childID, _ := step.Output["runId"].(string)
			child, err := worker.Read(ctx, childID)
			if err != nil || child.Status != "queued" {
				t.Fatalf("detached step should finish while its child is queued: %+v (%v)", child, err)
			}
			detachedStarted = true
		}
		if waited && detachedStarted {
			return
		}
	}
	t.Fatal("expected both forms of child admission within eight deliveries")
}
