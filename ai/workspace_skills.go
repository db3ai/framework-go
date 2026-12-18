package ai

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
)

//go:embed workspace-skills.sh
var workspaceSkillCommand string

const workspaceSkillChunkBytes = 32_768
const workspaceManifestEnd = "db3-skill-manifests-end"

var skillPathSegment = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)

// SkillWorkspace runs the framework's fixed skill commands in an application-selected POSIX workspace.
type SkillWorkspace interface {
	// RunSkillCommand runs from the workspace root and observes the context's deadline.
	RunSkillCommand(ctx context.Context, command string) (SkillCommandResult, error)
}

// SkillCommandResult is the completed workspace process output. A truncated stdout is rejected during discovery.
type SkillCommandResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// WorkspaceSkillDiscovery reports usable skill descriptors and per-manifest authoring problems.
type WorkspaceSkillDiscovery struct {
	Skills   []AgentSkill
	Problems []string
}

// WorkspaceSkills lists project skills relative to the workspace root. An empty directory selects .agents/skills.
func WorkspaceSkills(ctx context.Context, workspace SkillWorkspace, directory string) (WorkspaceSkillDiscovery, error) {
	if directory == "" {
		directory = ".agents/skills"
	}
	if !validWorkspaceSkillPath(directory) {
		return WorkspaceSkillDiscovery{}, errors.New("skill discovery requires a relative directory inside the workspace")
	}
	output, err := runWorkspaceSkillCommand(ctx, workspace, "discover", directory)
	if err != nil {
		return WorkspaceSkillDiscovery{}, err
	}
	records := strings.Split(strings.TrimRight(output, "\n"), "\n")
	if records[len(records)-1] != workspaceManifestEnd {
		return WorkspaceSkillDiscovery{}, errors.New("incomplete workspace skill discovery")
	}
	discovery := WorkspaceSkillDiscovery{Skills: []AgentSkill{}, Problems: []string{}}
	for _, record := range records[:len(records)-1] {
		path, markdown, folder, err := decodeWorkspaceSkillRecord(record, directory)
		if err != nil {
			return WorkspaceSkillDiscovery{}, err
		}
		parsed, err := ParseSkill(markdown, folder)
		if err != nil {
			discovery.Problems = append(discovery.Problems, fmt.Sprintf("%s: %s", path, err))
			continue
		}
		discovery.Skills = append(discovery.Skills, AgentSkill{Name: parsed.Name, Description: parsed.Description, Path: path})
	}
	return discovery, nil
}

// decodeWorkspaceSkillRecord checks the portable wire format before exposing an app-owned skill path.
func decodeWorkspaceSkillRecord(record, directory string) (path, markdown, folder string, err error) {
	fields := strings.Split(record, "\t")
	if len(fields) != 2 {
		return "", "", "", errors.New("invalid workspace skill record")
	}
	values := [2]string{}
	for index, field := range fields {
		bytes, err := base64.StdEncoding.DecodeString(field)
		if err != nil || base64.StdEncoding.EncodeToString(bytes) != field {
			return "", "", "", errors.New("invalid workspace skill encoding")
		}
		values[index] = strings.ToValidUTF8(string(bytes), "\uFFFD")
	}
	path, markdown = values[0], values[1]
	suffix, inside := strings.CutPrefix(path, directory+"/")
	folder, filename, divided := strings.Cut(suffix, "/")
	if !inside || !divided || folder == "" || filename != "SKILL.md" {
		return "", "", "", errors.New("invalid workspace skill path")
	}
	return path, markdown, folder, nil
}

type workspaceSkillFile struct {
	name, path, text string
}

// InstallSkills publishes a read-only snapshot in an app-owned absolute cache path outside the checkout.
// The returned descriptors refer to installed SKILL.md paths. Files under scripts/ are executable.
func InstallSkills(ctx context.Context, workspace SkillWorkspace, skills []AgentSkill, directory string) ([]AgentSkill, error) {
	if err := validateWorkspaceSkillCache(directory); err != nil {
		return nil, err
	}
	selected, files, revision, err := planWorkspaceSkills(skills)
	if err != nil {
		return nil, err
	}
	current, err := runWorkspaceSkillCommand(ctx, workspace, "probe", directory)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(current) != revision {
		var nonce [16]byte
		rand.Read(nonce[:])
		generation := hex.EncodeToString(nonce[:])
		if err := publishWorkspaceSkills(ctx, workspace, directory, generation, revision, files); err != nil {
			_, cleanup := runWorkspaceSkillCommand(context.WithoutCancel(ctx), workspace, "discard", directory, generation)
			return nil, errors.Join(err, cleanup)
		}
	}
	for index, skill := range selected {
		if skill.Files != nil {
			selected[index].Path = directory + "/" + skill.Name + "/SKILL.md"
			selected[index].Files = nil
		}
	}
	return selected, nil
}

// RecoverSkillsInstallation repairs an interrupted publication once the app stops all installers for the cache.
func RecoverSkillsInstallation(ctx context.Context, workspace SkillWorkspace, directory string) error {
	if err := validateWorkspaceSkillCache(directory); err != nil {
		return err
	}
	_, err := runWorkspaceSkillCommand(ctx, workspace, "recover", directory)
	return err
}

// planWorkspaceSkills validates every selected file and computes the content revision without workspace I/O.
func planWorkspaceSkills(skills []AgentSkill) ([]AgentSkill, []workspaceSkillFile, string, error) {
	selected := make([]AgentSkill, 0, len(skills))
	indexes := make(map[string]int, len(skills))
	for _, skill := range skills {
		if index, exists := indexes[skill.Name]; exists {
			selected[index] = skill
			continue
		}
		indexes[skill.Name] = len(selected)
		selected = append(selected, skill)
	}
	hash := sha256.New()
	hash.Write([]byte("db3-workspace-skills-v1\x00"))
	var files []workspaceSkillFile
	for _, name := range slices.Sorted(maps.Keys(indexes)) {
		skill := selected[indexes[name]]
		if !validSkillName(name) {
			return nil, nil, "", fmt.Errorf("%w: skill names use 1–64 lowercase letters, digits and single hyphens", ErrSkillFormat)
		}
		if skill.Files == nil {
			continue
		}
		if _, exists := skill.Files["SKILL.md"]; !exists {
			return nil, nil, "", fmt.Errorf("%w: the skill %q requires SKILL.md", ErrSkillFormat, name)
		}
		fmt.Fprintf(hash, "%s\x00", name)
		for _, path := range slices.Sorted(maps.Keys(skill.Files)) {
			if !validWorkspaceSkillPath(path) {
				return nil, nil, "", fmt.Errorf("%w: the skill %q has an unsafe file path", ErrSkillFormat, name)
			}
			body := strings.ToValidUTF8(skill.Files[path], "\uFFFD")
			fmt.Fprintf(hash, "%s\x00%d\x00%s", path, len(body), body)
			files = append(files, workspaceSkillFile{name, path, body})
		}
		hash.Write([]byte{0})
	}
	return selected, files, hex.EncodeToString(hash.Sum(nil)[:8]), nil
}

// publishWorkspaceSkills stages bounded file chunks before promoting the completed revision.
func publishWorkspaceSkills(ctx context.Context, workspace SkillWorkspace, directory, generation, revision string, files []workspaceSkillFile) error {
	if _, err := runWorkspaceSkillCommand(ctx, workspace, "prepare", directory, generation); err != nil {
		return err
	}
	for _, file := range files {
		for offset := 0; offset < max(len(file.text), 1); offset += workspaceSkillChunkBytes {
			chunk := file.text[offset:min(len(file.text), offset+workspaceSkillChunkBytes)]
			encoded := base64.StdEncoding.EncodeToString([]byte(chunk))
			if _, err := runWorkspaceSkillCommand(ctx, workspace, "write", directory, generation, file.name, file.path, encoded); err != nil {
				return err
			}
		}
	}
	_, err := runWorkspaceSkillCommand(ctx, workspace, "publish", directory, generation, revision)
	return err
}

// validateWorkspaceSkillCache requires the caller to name a specific absolute cache directory.
func validateWorkspaceSkillCache(directory string) error {
	path, absolute := strings.CutPrefix(directory, "/")
	if !absolute || !validWorkspaceSkillPath(path) {
		return errors.New("the skill cache requires an absolute path with ordinary directory names")
	}
	return nil
}

// validWorkspaceSkillPath allows portable path components with no parent, current or empty segments.
func validWorkspaceSkillPath(path string) bool {
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "." || segment == ".." || !skillPathSegment.MatchString(segment) {
			return false
		}
	}
	return true
}

// runWorkspaceSkillCommand quotes data as arguments and bounds each invocation of the packaged command.
func runWorkspaceSkillCommand(ctx context.Context, workspace SkillWorkspace, operation, directory string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var command strings.Builder
	command.WriteString("sh -s --")
	for _, arg := range append([]string{operation, directory}, args...) {
		command.WriteString(" '" + strings.ReplaceAll(arg, "'", "'\\''") + "'")
	}
	command.WriteString(" <<'DB3_WORKSPACE_SKILLS'\n" + workspaceSkillCommand + "\nDB3_WORKSPACE_SKILLS")
	result, err := workspace.RunSkillCommand(ctx, command.String())
	if err != nil {
		return "", fmt.Errorf("workspace skill %s: %w", operation, err)
	}
	if result.ExitCode != 0 {
		detail := strings.TrimSpace(result.Stderr)
		if detail == "" {
			detail = fmt.Sprintf("exit code %d", result.ExitCode)
		}
		return "", fmt.Errorf("workspace skill %s: %s", operation, detail)
	}
	return result.Stdout, nil
}
