package ai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

type skillContractWorkspace struct {
	root        string
	operations  []string
	failPublish bool
	truncate    bool
}

// RunSkillCommand executes the SDK's fixed workspace operations in an isolated test directory.
func (workspace *skillContractWorkspace) RunSkillCommand(ctx context.Context, command string) (SkillCommandResult, error) {
	operation, _, _ := strings.Cut(strings.TrimPrefix(command, "sh -s -- '"), "'")
	workspace.operations = append(workspace.operations, operation)
	if operation == "publish" && workspace.failPublish {
		return SkillCommandResult{}, errors.New("fixture refused publication")
	}
	process := exec.CommandContext(ctx, "sh", "-c", command)
	process.Dir = workspace.root
	var stdout, stderr bytes.Buffer
	process.Stdout, process.Stderr = &stdout, &stderr
	err := process.Run()
	var exited *exec.ExitError
	if err != nil && !errors.As(err, &exited) {
		return SkillCommandResult{}, err
	}
	result := SkillCommandResult{Stdout: stdout.String(), Stderr: stderr.String(), ExitCode: process.ProcessState.ExitCode()}
	if workspace.truncate && len(result.Stdout) > 16 {
		result.Stdout = result.Stdout[:16]
	}
	return result, nil
}

// TestSharedWorkspaceSkills checks the same isolated workspace scenarios and revision as the other editions.
func TestSharedWorkspaceSkills(t *testing.T) {
	contracts := os.Getenv("DB3_CONTRACTS_DIR")
	if contracts == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the workspace skill cases")
	}
	var fixture struct {
		Version              int
		FileSkill, PathSkill AgentSkill
		LargeFile            struct {
			Path, Text string
			Repeat     int
		}
		ProjectFiles                  map[string]string
		InvalidFile, ExpectedRevision string
	}
	if err := json.Unmarshal([]byte(readSkillFixtureFile(t, filepath.Join(contracts, "fixtures/workspace-skills-v1.json"))), &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("read workspace skills contract: %v", err)
	}
	root := t.TempDir()
	t.Cleanup(func() {
		if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err == nil && entry.IsDir() {
				return os.Chmod(path, 0o700)
			}
			return err
		}); err != nil {
			t.Error(err)
		}
	})
	cache := filepath.Join(root, "cache")
	workspace := &skillContractWorkspace{root: filepath.Join(root, "checkout")}
	for path, text := range fixture.ProjectFiles {
		writeSkillFixtureFile(t, filepath.Join(workspace.root, path), text)
	}
	ctx := t.Context()
	discovered, err := WorkspaceSkills(ctx, workspace, "")
	if err != nil || !reflect.DeepEqual(discovered.Skills, []AgentSkill{fixture.PathSkill}) {
		t.Fatalf("discover project skills: %+v, %v", discovered, err)
	}
	var problems []string
	for _, problem := range discovered.Problems {
		path, _, _ := strings.Cut(problem, ":")
		problems = append(problems, path)
	}
	if !slices.Equal(problems, []string{".agents/skills/broken/SKILL.md", ".agents/skills/wrong-folder/SKILL.md"}) {
		t.Fatalf("unexpected manifest problems: %v", problems)
	}
	workspace.truncate = true
	if _, err := WorkspaceSkills(ctx, workspace, ""); err == nil || !strings.Contains(err.Error(), "incomplete") {
		t.Fatalf("truncated discovery must fail: %v", err)
	}
	workspace.truncate = false

	skill := fixture.FileSkill
	skill.Files[fixture.LargeFile.Path] = strings.Repeat(fixture.LargeFile.Text, fixture.LargeFile.Repeat)
	installed, err := InstallSkills(ctx, workspace, []AgentSkill{skill, fixture.PathSkill}, cache)
	expected := AgentSkill{Name: skill.Name, Description: skill.Description, Path: filepath.Join(cache, skill.Name, "SKILL.md")}
	if err != nil || !reflect.DeepEqual(installed, []AgentSkill{expected, fixture.PathSkill}) {
		t.Fatalf("install workspace skills: %+v, %v", installed, err)
	}
	for path, text := range skill.Files {
		target := filepath.Join(cache, skill.Name, path)
		if readSkillFixtureFile(t, target) != text {
			t.Fatalf("changed file contents: %s", path)
		}
		info, err := os.Stat(target)
		if err != nil {
			t.Fatal(err)
		}
		var executable fs.FileMode
		if strings.HasPrefix(path, "scripts/") {
			executable = 0o111
		}
		if mode := info.Mode(); mode&0o222 != 0 || mode&0o111 != executable {
			t.Fatalf("unexpected file mode for %s: %v", path, mode)
		}
	}
	marker := filepath.Join(cache, ".version")
	version := readSkillFixtureFile(t, marker)
	if strings.TrimSpace(version) != fixture.ExpectedRevision {
		t.Fatalf("installed revision %q, want %q", version, fixture.ExpectedRevision)
	}
	workspace.operations = nil
	if _, err := InstallSkills(ctx, workspace, []AgentSkill{fixture.PathSkill, skill}, cache); err != nil || !slices.Equal(workspace.operations, []string{"probe"}) {
		t.Fatalf("same version must require only a probe: %v, %v", workspace.operations, err)
	}
	workspace.operations = nil
	next := AgentSkill{Name: skill.Name, Description: skill.Description, Files: map[string]string{"SKILL.md": skill.Files["SKILL.md"] + "Updated.\n", fixture.InvalidFile: "invalid"}}
	if _, err := InstallSkills(ctx, workspace, []AgentSkill{next}, cache); !errors.Is(err, ErrSkillFormat) || len(workspace.operations) != 0 {
		t.Fatalf("invalid file must fail before contacting the workspace: %v", err)
	}
	delete(next.Files, fixture.InvalidFile)
	workspace.failPublish = true
	if _, err := InstallSkills(ctx, workspace, []AgentSkill{next}, cache); err == nil || !strings.Contains(err.Error(), "refused publication") {
		t.Fatalf("expected injected publication failure: %v", err)
	}
	assertSkillFixtureSnapshot(t, root, marker, version)

	guard := cache + ".db3-install"
	writeSkillFixtureFile(t, filepath.Join(guard, "owner"), "db3-skills-v1\n")
	if err := os.Rename(cache, filepath.Join(guard, "previous")); err != nil {
		t.Fatal(err)
	}
	if err := RecoverSkillsInstallation(ctx, workspace, cache); err != nil {
		t.Fatal(err)
	}
	assertSkillFixtureSnapshot(t, root, marker, version)

	workspace.failPublish = false
	if _, err := InstallSkills(ctx, workspace, []AgentSkill{next}, cache); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cache, skill.Name, "scripts")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("superseded script directory must be removed: %v", err)
	}
	unrelated := filepath.Join(root, "unrelated")
	owned := filepath.Join(unrelated, "owned.txt")
	writeSkillFixtureFile(t, owned, "belongs to the app")
	if _, err := InstallSkills(ctx, workspace, []AgentSkill{next}, unrelated); err == nil || readSkillFixtureFile(t, owned) != "belongs to the app" {
		t.Fatalf("the installer must preserve a populated unmarked directory: %v", err)
	}
}

// assertSkillFixtureSnapshot confirms the original cache is usable and its staging directories are gone.
func assertSkillFixtureSnapshot(t *testing.T, root, marker, version string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 2 || entries[0].Name() != "cache" || entries[1].Name() != "checkout" {
		t.Fatalf("expected a clean workspace root: %v, %v", entries, err)
	}
	if readSkillFixtureFile(t, marker) != version {
		t.Fatal("the previous complete version was lost")
	}
}

// writeSkillFixtureFile writes test data into a disposable workspace or its cache parent.
func writeSkillFixtureFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

// readSkillFixtureFile loads the shared input or the exact bytes produced by a workspace operation.
func readSkillFixtureFile(t *testing.T, path string) string {
	t.Helper()
	bytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(bytes)
}
