package ai

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// TestSharedAgentSkills exercises the same frontmatter and file reads as the other editions.
func TestSharedAgentSkills(t *testing.T) {
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared Agent Skills cases")
	}
	type source struct {
		Folder   string
		Markdown string
		Expected ParsedSkill
	}
	var fixture struct {
		Version     int
		Valid       []source
		Invalid     []source
		Files       map[string]string
		Replacement AgentSkill
		Notes       struct{ Skill, Reference, Unlisted string }
	}
	raw, err := os.ReadFile(filepath.Join(root, "fixtures", "agent-skills-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil || fixture.Version != 1 {
		t.Fatalf("read Agent Skills contract: %v", err)
	}
	for _, entry := range fixture.Valid {
		parsed, err := ParseSkill(entry.Markdown, entry.Folder)
		if err != nil || parsed != entry.Expected {
			t.Fatalf("parse %s: %+v, %v", entry.Folder, parsed, err)
		}
	}
	for _, entry := range fixture.Invalid {
		if _, err := ParseSkill(entry.Markdown, entry.Folder); !errors.Is(err, ErrSkillFormat) {
			t.Fatalf("invalid %s must return ErrSkillFormat: %v", entry.Folder, err)
		}
	}

	skill, err := SkillFromFiles("release-check", fixture.Files)
	if err != nil {
		t.Fatal(err)
	}
	override := MergeSkills([]AgentSkill{skill}, []AgentSkill{fixture.Replacement})
	if !reflect.DeepEqual(override, []AgentSkill{fixture.Replacement}) || !strings.Contains(SkillInstructions(override), fixture.Replacement.Path) {
		t.Fatalf("expected workspace skill to replace the files: %+v", override)
	}
	if tools, err := SkillTools(override); err != nil || len(tools) != 0 {
		t.Fatalf("path-backed skills must use the workspace reader: %v", err)
	}
	if strings.Contains(SkillInstructions([]AgentSkill{skill}), fixture.Files["references/checklist.md"]) {
		t.Fatal("skill contents must stay out of initial instructions")
	}
	tools, err := SkillTools([]AgentSkill{skill})
	if err != nil || len(tools) != 1 {
		t.Fatalf("file-backed skills require skill_open: %v", err)
	}
	for _, tc := range []struct {
		name, file string
		expected   map[string]string
	}{
		{skill.Name, "null", map[string]string{"name": skill.Name, "file": "SKILL.md", "content": fixture.Files["SKILL.md"]}},
		{skill.Name, `"references/checklist.md"`, map[string]string{"name": skill.Name, "file": "references/checklist.md", "content": fixture.Files["references/checklist.md"]}},
		{fixture.Notes.Unlisted, "null", map[string]string{"error": `No skill is named "` + fixture.Notes.Unlisted + `".`}},
	} {
		request := `{"name":"` + tc.name + `","file":` + tc.file + "}"
		actual, err := tools[0].Call(t.Context(), json.RawMessage(request))
		if err != nil || !reflect.DeepEqual(actual, tc.expected) {
			t.Fatalf("skill %s file %s: %+v, %v", tc.name, tc.file, actual, err)
		}
	}
	packaged, err := BuiltInSkills()
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range packaged {
		if entry.Name == fixture.Notes.Skill && entry.Files[fixture.Notes.Reference] != "" {
			return
		}
	}
	t.Fatal("the packaged skill must include the registered reference")
}
