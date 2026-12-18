package notes_test

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/ai"
)

type agentEditInput struct {
	Definition   json.RawMessage
	Instructions string
}

type agentEditFixture struct {
	Name                    string
	Original                agentEditInput
	Updates                 [2]agentEditInput
	UnpublishedInstructions string
	UnrelatedFile           string
}

// TestDefinedAgentEditsContract exercises the shared revision, exclusion and recovery cases on disk.
func TestDefinedAgentEditsContract(t *testing.T) {
	fixture := loadAgentEditFixture(t)
	root := t.TempDir()
	folder := filepath.Join(root, fixture.Name)
	state := filepath.Join(root, ".db3", fixture.Name+".json")
	guard := filepath.Join(root, ".db3", fixture.Name+".lock")
	store := ai.NewFileAgentStore(root)
	peer := ai.NewFileAgentStore(root)
	base, err := store.Write(fixture.Original.Definition, fixture.Original.Instructions, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(fixture.Original.Definition, fixture.Original.Instructions, nil); !errors.Is(err, ai.ErrAgentDefinitionConflict) {
		t.Fatalf("duplicate creation = %v", err)
	}
	extra := filepath.Join(folder, "maintainer-notes.txt")
	writeEditFile(t, extra, fixture.UnrelatedFile)

	type result struct {
		id  int
		err error
	}
	start := make(chan struct{})
	results := make(chan result, len(fixture.Updates))
	for id, input := range fixture.Updates {
		go func() {
			<-start
			_, err := ai.NewFileAgentStore(root).Write(input.Definition, input.Instructions, &base.Revision)
			results <- result{id: id, err: err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || !errors.Is(second.err, ai.ErrAgentDefinitionConflict) {
		t.Fatalf("expected one save and one conflict: %v, %v", first.err, second.err)
	}
	winner := fixture.Updates[first.id]
	expected, err := ai.FormatAgentFiles(winner.Definition, winner.Instructions)
	if err != nil {
		t.Fatal(err)
	}
	jsonPath, promptPath := filepath.Join(folder, "agent.json"), filepath.Join(folder, "instructions.md")
	if readEditFile(t, jsonPath) != expected.JSON || readEditFile(t, promptPath) != expected.Instructions || readEditFile(t, extra) != fixture.UnrelatedFile {
		t.Fatal("save did not publish the winning pair and preserve the unrelated file")
	}
	if err := store.Remove(fixture.Name, base.Revision); !errors.Is(err, ai.ErrAgentDefinitionConflict) {
		t.Fatalf("stale remove = %v", err)
	}
	if err := os.Mkdir(guard, 0700); err != nil {
		t.Fatal(err)
	}
	if recovered, err := store.Recover(fixture.Name); err != nil || !recovered {
		t.Fatalf("clear interrupted cleanup after commit: %v", err)
	}
	if agent, err := peer.Read(fixture.Name); err != nil || agent == nil || agent.Revision != expected.Revision {
		t.Fatalf("read committed save after cleanup: %v", err)
	}
	checkUnwritableAgentFolder(t, folder, store, fixture, expected.Revision)

	// Reproduce the persisted state left by an interrupted process after its first file rename.
	interrupt := func(id string, before map[string]any) {
		t.Helper()
		if err := os.Mkdir(guard, 0700); err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(map[string]any{"version": 1, "id": id, "before": before})
		if err != nil {
			t.Fatal(err)
		}
		writeEditFile(t, state, string(data))
	}
	before := map[string]any{"folder": true, "definition": expected.JSON, "instructions": expected.Instructions}
	interrupt("interrupted-save", before)
	writeEditFile(t, promptPath, fixture.UnpublishedInstructions)
	if agent, err := peer.Read(fixture.Name); err != nil || agent == nil || agent.Revision != expected.Revision || agent.Instructions != expected.Instructions {
		t.Fatalf("read while editing: %v", err)
	}
	if _, err := peer.Write(fixture.Original.Definition, fixture.Original.Instructions, &expected.Revision); !errors.Is(err, ai.ErrAgentDefinitionConflict) {
		t.Fatalf("write against abandoned guard = %v", err)
	}
	if recovered, err := store.Recover(fixture.Name); err != nil || !recovered {
		t.Fatalf("recover incomplete save: %v", err)
	}
	if readEditFile(t, jsonPath) != expected.JSON || readEditFile(t, promptPath) != expected.Instructions {
		t.Fatal("recover restored different bytes")
	}
	if recovered, err := store.Recover(fixture.Name); err != nil || recovered {
		t.Fatalf("repeat recovery = %v, %v", recovered, err)
	}

	interrupt("interrupted-removal", before)
	if err := os.Rename(folder, filepath.Join(guard, "removed")); err != nil {
		t.Fatal(err)
	}
	if agents, err := peer.List(); err != nil || len(agents) != 1 || agents[0].Revision != expected.Revision {
		t.Fatalf("list while removing agent: %v", err)
	}
	if recovered, err := store.Recover(fixture.Name); err != nil || !recovered || readEditFile(t, extra) != fixture.UnrelatedFile {
		t.Fatalf("recover incomplete removal: %v", err)
	}
	if err := store.Remove(fixture.Name, expected.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(fixture.Original.Definition, fixture.Original.Instructions, &expected.Revision); !errors.Is(err, ai.ErrAgentDefinitionConflict) {
		t.Fatalf("resurrection from a removed revision: %v", err)
	}
	if agents, err := peer.List(); err != nil || len(agents) != 0 {
		t.Fatalf("list after removal: %v", err)
	}

	interrupt("interrupted-creation", map[string]any{"folder": false, "definition": nil, "instructions": nil})
	if err := os.Mkdir(folder, 0755); err != nil {
		t.Fatal(err)
	}
	writeEditFile(t, promptPath, fixture.UnpublishedInstructions)
	if agent, err := peer.Read(fixture.Name); err != nil || agent != nil {
		t.Fatalf("read while creating agent: %v", err)
	}
	if recovered, err := store.Recover(fixture.Name); err != nil || !recovered {
		t.Fatalf("recover incomplete creation: %v", err)
	}
	if _, err := os.Lstat(folder); !os.IsNotExist(err) {
		t.Fatalf("new folder after rollback: %v", err)
	}
}

// checkUnwritableAgentFolder verifies automatic rollback when permissions prevent a real file rename.
func checkUnwritableAgentFolder(t *testing.T, folder string, store ai.FileAgentStore, fixture agentEditFixture, revision string) {
	t.Helper()
	if err := os.Chmod(folder, 0555); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Chmod(folder, 0755); err != nil {
			t.Error(err)
		}
	}()
	probePath := filepath.Join(folder, ".permission-test")
	probe, err := os.OpenFile(probePath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err == nil {
		if err := errors.Join(probe.Close(), os.Remove(probePath)); err != nil {
			t.Fatal(err)
		}
		return
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatal(err)
	}
	if _, err := store.Write(fixture.Original.Definition, fixture.Original.Instructions, &revision); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("save with an unwritable folder = %v", err)
	}
	if agent, err := store.Read(fixture.Name); err != nil || agent == nil || agent.Revision != revision {
		t.Fatalf("read after a failed save = %v", err)
	}
	if recovered, err := store.Recover(fixture.Name); err != nil || recovered {
		t.Fatalf("cleanup after a failed save = %v, %v", recovered, err)
	}
}

// TestDefinedAgentEditInterchange edits the scratch checkout created by a TypeScript process.
func TestDefinedAgentEditInterchange(t *testing.T) {
	root := os.Getenv("DB3_AGENT_EDIT_INTEROP_ROOT")
	if root == "" {
		t.Skip("run through the shared agent edit interchange test")
	}
	if !filepath.IsAbs(root) || filepath.Dir(root) != filepath.Clean(os.TempDir()) || !strings.HasPrefix(filepath.Base(root), "db3-agent-edit-interchange-") {
		t.Fatal("a disposable agent edit directory is required")
	}
	fixture := loadAgentEditFixture(t)
	store := ai.NewFileAgentStore(root)
	before, err := ai.FormatAgentFiles(fixture.Original.Definition, fixture.Original.Instructions)
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.Read(fixture.Name)
	if err != nil || agent == nil || agent.Revision != before.Revision {
		t.Fatalf("read the TypeScript revision: %v", err)
	}
	update := fixture.Updates[0]
	if _, err = store.Write(update.Definition, update.Instructions, &before.Revision); err != nil {
		t.Fatal(err)
	}
}

// loadAgentEditFixture reads the identical first and subsequent edits used by each edition.
func loadAgentEditFixture(t *testing.T) agentEditFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run shared agent editing cases")
	}
	var fixture agentEditFixture
	if err := json.Unmarshal([]byte(readEditFile(t, filepath.Join(root, "fixtures", "agent-edits-v1.json"))), &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

// readEditFile reads a fixture or observes saved bytes independently of the framework reader.
func readEditFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// writeEditFile injects bytes into this test's disposable workspace.
func writeEditFile(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}
