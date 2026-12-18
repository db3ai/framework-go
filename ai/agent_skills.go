package ai

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
)

// ErrSkillFormat identifies invalid Agent Skills frontmatter or metadata.
var ErrSkillFormat = errors.New("invalid agent skill")

var skillName = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
var skillKey = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]*$`)

// validSkillName checks the portable skill name used in paths and agent instructions.
func validSkillName(name string) bool {
	return len(name) <= 64 && skillName.MatchString(name)
}

// AgentSkill describes an app-selected guide and either its text files or its workspace path.
type AgentSkill struct {
	Name        string            `json:"name"`
	Description string            `json:"description"`
	Path        string            `json:"path,omitempty"`
	Files       map[string]string `json:"files,omitempty"`
}

// ParsedSkill contains the validated SKILL.md frontmatter and instruction body.
type ParsedSkill struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Body        string `json:"body"`
}

// ParseSkill reads the Agent Skills frontmatter. A nonempty folder must match the declared name.
func ParseSkill(text, folder string) (ParsedSkill, error) {
	lines := strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	if lines[0] != "---" {
		return ParsedSkill{}, fmt.Errorf("%w: SKILL.md must start with frontmatter between --- lines", ErrSkillFormat)
	}
	close := slices.Index(lines[1:], "---")
	if close < 0 {
		return ParsedSkill{}, fmt.Errorf("%w: SKILL.md must start with frontmatter between --- lines", ErrSkillFormat)
	}
	values := skillFrontmatter(lines[1 : close+1])
	name := values["name"]
	description := strings.Join(strings.Fields(values["description"]), " ")
	if err := validateSkillMetadata(name, description); err != nil {
		return ParsedSkill{}, err
	}
	if folder != "" && folder != name {
		return ParsedSkill{}, fmt.Errorf("%w: skill name must match its folder", ErrSkillFormat)
	}
	return ParsedSkill{Name: name, Description: description, Body: strings.TrimSpace(strings.Join(lines[close+2:], "\n"))}, nil
}

// skillFrontmatter reads the plain, quoted and block values supported by the TypeScript parser.
func skillFrontmatter(lines []string) map[string]string {
	values := make(map[string]string, 2)
	for index := 0; index < len(lines); index++ {
		key, value, ok := strings.Cut(lines[index], ":")
		if !ok || !skillKey.MatchString(key) {
			continue
		}
		value = strings.TrimSpace(value)
		switch value {
		case ">", ">-", ">+", "|", "|-", "|+":
			var parts []string
			for index+1 < len(lines) {
				next := lines[index+1]
				if next != "" && strings.TrimLeft(next, " \t") == next && strings.TrimSpace(next) != "" {
					break
				}
				parts = append(parts, strings.TrimSpace(next))
				index++
			}
			separator := "\n"
			if value[0] == '>' {
				separator = " "
			}
			value = strings.TrimSpace(strings.Join(parts, separator))
		default:
			if len(value) >= 2 && value[0] == value[len(value)-1] {
				switch value[0] {
				case '"':
					value = strings.ReplaceAll(value[1:len(value)-1], `\"`, `"`)
				case '\'':
					value = strings.ReplaceAll(value[1:len(value)-1], "''", "'")
				}
			}
		}
		if key == "name" || key == "description" {
			values[key] = value
		}
	}
	return values
}

// validateSkillMetadata applies the shared folder-name and description limits.
func validateSkillMetadata(name, description string) error {
	if !validSkillName(name) {
		return fmt.Errorf("%w: skill names use 1–64 lowercase letters, digits and single hyphens", ErrSkillFormat)
	}
	if strings.TrimSpace(description) == "" || utf16Units(description) > 1024 {
		return fmt.Errorf("%w: skills require a description of 1–1024 characters", ErrSkillFormat)
	}
	return nil
}

// SkillFromFiles validates one folder and snapshots the text available to the agent.
func SkillFromFiles(folder string, files map[string]string) (AgentSkill, error) {
	markdown, exists := files["SKILL.md"]
	if !exists || folder == "" {
		return AgentSkill{}, fmt.Errorf("%w: a skill folder requires SKILL.md", ErrSkillFormat)
	}
	parsed, err := ParseSkill(markdown, folder)
	if err != nil {
		return AgentSkill{}, err
	}
	return AgentSkill{Name: parsed.Name, Description: parsed.Description, Files: maps.Clone(files)}, nil
}

// MergeSkills applies lists from general to specific and returns one skill per name in name order.
func MergeSkills(lists ...[]AgentSkill) []AgentSkill {
	byName := make(map[string]AgentSkill)
	for _, list := range lists {
		for _, skill := range list {
			byName[skill.Name] = skill
		}
	}
	result := make([]AgentSkill, 0, len(byName))
	for _, name := range slices.Sorted(maps.Keys(byName)) {
		result = append(result, byName[name])
	}
	return result
}

//go:embed built-in-skills.json
var builtInSkillFiles []byte

var loadBuiltInSkills = sync.OnceValues(decodeBuiltInSkills)

// decodeBuiltInSkills validates the portable catalogue bundled at build time.
func decodeBuiltInSkills() ([]AgentSkill, error) {
	var files map[string]map[string]string
	if err := json.Unmarshal(builtInSkillFiles, &files); err != nil {
		return nil, err
	}
	result := make([]AgentSkill, 0, len(files))
	for _, name := range slices.Sorted(maps.Keys(files)) {
		skill, err := SkillFromFiles(name, files[name])
		if err != nil {
			return nil, err
		}
		result = append(result, skill)
	}
	return result, nil
}

// BuiltInSkills returns a caller-owned copy of the framework's bundled skill list and files.
func BuiltInSkills() ([]AgentSkill, error) {
	source, err := loadBuiltInSkills()
	if err != nil {
		return nil, err
	}
	result := slices.Clone(source)
	for index := range result {
		result[index].Files = maps.Clone(result[index].Files)
	}
	return result, nil
}
