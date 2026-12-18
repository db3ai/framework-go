package flows

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// graphFixture contains project-independent inputs for all three compilers.
type graphFixture struct {
	Blocks           []Block
	Definition       json.RawMessage
	Order            []string
	ArchiveAncestors []string
	RouteExits       []string
	Invalid          []struct {
		At    []any
		Value any
		Issue string
	}
	Runs []struct {
		Name    string
		Input   Values
		Output  Values
		Skipped []string
	}
	Replay replayCase
}

type replayCase struct {
	Input       Values
	Replacement Values
	Label       string
	Original    string
	Latest      string
	Replaced    string
}

// readGraphFixture loads the same declaration and mutation vectors as TypeScript.
func readGraphFixture(t *testing.T) graphFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("Run the shared edition checker to supply DB3_CONTRACTS_DIR.")
	}
	source, err := os.ReadFile(filepath.Join(root, "fixtures", "flow-graph-v2.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture graphFixture
	if err := json.Unmarshal(source, &fixture); err != nil {
		t.Fatal(err)
	}
	fixture.Definition, err = os.ReadFile(filepath.Join(root, "fixtures", "note-intake.flow.json"))
	if err != nil {
		t.Fatal(err)
	}
	return fixture
}

// TestFlowGraphContract verifies the portable order, branching metadata and
// validation paths through the native source parser and compiler.
func TestFlowGraphContract(t *testing.T) {
	fixture := readGraphFixture(t)
	compiler, err := NewCompiler(fixture.Blocks...)
	if err != nil {
		t.Fatal(err)
	}
	var definition Definition
	if err := json.Unmarshal(fixture.Definition, &definition); err != nil {
		t.Fatal(err)
	}
	source, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(source, &definition); err != nil {
		t.Fatal(err)
	}
	compiled, err := compiler.Compile(definition)
	if err != nil {
		t.Fatal(err)
	}
	order := make([]string, len(compiled.Steps))
	for index, step := range compiled.Steps {
		order[index] = step.Name
	}
	if !slices.Equal(order, fixture.Order) {
		t.Errorf("order = %v, want %v", order, fixture.Order)
	}
	if ancestors := slices.Sorted(maps.Keys(compiled.ByName["archive"].Ancestors)); !slices.Equal(ancestors, fixture.ArchiveAncestors) {
		t.Errorf("archive ancestors = %v, want %v", ancestors, fixture.ArchiveAncestors)
	}
	if exits := compiled.ByName["route"].Exits; !slices.Equal(exits, fixture.RouteExits) {
		t.Errorf("route exits = %v, want %v", exits, fixture.RouteExits)
	}
	for _, invalid := range fixture.Invalid {
		var raw any
		if err := json.Unmarshal(fixture.Definition, &raw); err != nil {
			t.Fatal(err)
		}
		changeValue(raw, invalid.At, invalid.Value)
		problemSource, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		var problem Definition
		if err := json.Unmarshal(problemSource, &problem); err != nil {
			t.Fatal(err)
		}
		_, err = compiler.Compile(problem)
		var invalidGraph *DefinitionError
		if !errors.As(err, &invalidGraph) || !slices.ContainsFunc(invalidGraph.Issues, func(issue Issue) bool { return issue.Path == invalid.Issue }) {
			t.Errorf("%v should report %s, got %v", invalid.At, invalid.Issue, invalidGraph)
		}
	}
}

// TestFlowGraphRunContract executes the Notes preview through the native
// runtime. Provider responses are deterministic application callbacks.
func TestFlowGraphRunContract(t *testing.T) {
	fixture := readGraphFixture(t)
	compiler, err := NewCompiler(noteBlocks(fixture.Blocks)...)
	if err != nil {
		t.Fatal(err)
	}
	var definition Definition
	if err := json.Unmarshal(fixture.Definition, &definition); err != nil {
		t.Fatal(err)
	}
	graph, err := compiler.Compile(definition)
	if err != nil {
		t.Fatal(err)
	}
	for _, run := range fixture.Runs {
		t.Run(run.Name, func(t *testing.T) {
			result, err := graph.RunInline(t.Context(), run.Input, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(result.Output, run.Output) {
				t.Errorf("output = %#v, want %#v", result.Output, run.Output)
			}
			var skipped []string
			for name, step := range result.Steps {
				if step.Status == "skipped" {
					skipped = append(skipped, name)
				}
			}
			slices.Sort(skipped)
			if !slices.Equal(skipped, run.Skipped) {
				t.Errorf("skipped = %v, want %v", skipped, run.Skipped)
			}
		})
	}
}

// noteBlocks supplies deterministic app effects to the inline and SQL engines.
func noteBlocks(blocks []Block) []Block {
	handlers := map[string]Handler{
		"notes.normalise": func(_ context.Context, input, _ Values) (BlockResult, error) {
			return BlockResult{Output: Values{"body": strings.TrimSpace(input["body"].(string))}}, nil
		},
		"notes.summary": func(_ context.Context, input, _ Values) (BlockResult, error) {
			if input["body"] == "provider unavailable" {
				return BlockResult{}, &StepError{Message: "Provider unavailable."}
			}
			return BlockResult{Output: Values{"summary": "Summary of " + input["body"].(string)}}, nil
		},
		"notes.record": func(_ context.Context, input, _ Values) (BlockResult, error) {
			return BlockResult{Output: Values{"saved": input["label"]}}, nil
		},
	}
	result := slices.Clone(blocks)
	for index, block := range result {
		result[index].Run = handlers[block.Type]
	}
	return result
}

// changeValue applies one fixture mutation, preserving unrelated JSON fields.
func changeValue(root any, path []any, value any) {
	for index, key := range path {
		switch key := key.(type) {
		case float64:
			items := root.([]any)
			if index == len(path)-1 {
				items[int(key)] = value
			}
			root = items[int(key)]
		case string:
			fields := root.(map[string]any)
			if index == len(path)-1 {
				fields[key] = value
			}
			root = fields[key]
		}
	}
}
