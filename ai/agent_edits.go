package ai

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"slices"
	"strings"
	"unicode/utf8"
)

const agentEditDirectory = ".db3"

// ErrAgentDefinitionConflict means the base revision changed or another editor holds the agent.
var ErrAgentDefinitionConflict = errors.New("agent definition changed or is being edited")

// agentFileSnapshot preserves missing files separately from empty ones during rollback.
type agentFileSnapshot struct {
	Folder       bool    `json:"folder"`
	Definition   *string `json:"definition"`
	Instructions *string `json:"instructions"`
}

// agentEditState identifies a commit and supplies its previous snapshot until both files are published.
type agentEditState struct {
	Version int                `json:"version"`
	ID      string             `json:"id"`
	Before  *agentFileSnapshot `json:"before"`
}

// Write creates an agent when expectedRevision is nil or replaces the selected revision.
func (store FileAgentStore) Write(definition []byte, instructions string, expectedRevision *string) (StoredAgentDefinition, error) {
	parsed, err := ParseAgentDefinition(definition)
	if err != nil {
		return StoredAgentDefinition{}, err
	}
	files, err := formatAgentFiles(parsed, instructions)
	if err != nil {
		return StoredAgentDefinition{}, err
	}
	if err = os.MkdirAll(store.directory, 0755); err != nil {
		return StoredAgentDefinition{}, err
	}
	if err = store.edit(parsed.Name, expectedRevision, &files); err != nil {
		return StoredAgentDefinition{}, err
	}
	return StoredAgentDefinition{Definition: parsed, Instructions: files.Instructions, Revision: files.Revision, Path: parsed.Name}, nil
}

// Remove deletes the selected revision and its agent folder.
func (store FileAgentStore) Remove(name, expectedRevision string) error {
	return store.edit(name, &expectedRevision, nil)
}

// Recover restores the previous revision of an abandoned edit. Call with exclusive workspace access.
func (store FileAgentStore) Recover(name string) (bool, error) {
	if !agentFileName.MatchString(name) {
		return false, ErrAgentDefinitionConflict
	}
	root, err := os.OpenRoot(store.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer root.Close()
	if exists, err := agentDirectoryExists(root, agentEditDirectory); err != nil || !exists {
		return false, err
	}
	lock := agentEditLock(name)
	if exists, err := agentDirectoryExists(root, lock); err != nil || !exists {
		return false, err
	}
	state, err := readAgentEditState(root, name)
	if err != nil {
		return false, err
	}
	if state.Before != nil {
		if err := rollbackAgentEdit(root, name, state); err != nil {
			return false, err
		}
	}
	return true, root.RemoveAll(lock)
}

// edit holds one filesystem guard from the revision check through the final commit marker.
func (store FileAgentStore) edit(name string, expectedRevision *string, replacement *FormattedAgentFiles) (err error) {
	if !agentFileName.MatchString(name) {
		return ErrAgentDefinitionConflict
	}
	root, err := os.OpenRoot(store.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return ErrAgentDefinitionConflict
	}
	if err != nil {
		return err
	}
	defer root.Close()
	if err = ensureAgentDirectory(root, agentEditDirectory, 0700); err != nil {
		return err
	}
	lock := agentEditLock(name)
	if err = root.Mkdir(lock, 0700); errors.Is(err, fs.ErrExist) {
		return ErrAgentDefinitionConflict
	}
	if err != nil {
		return err
	}
	keepLock := false
	defer func() {
		if !keepLock {
			err = errors.Join(err, root.RemoveAll(lock))
		}
	}()
	state, err := readAgentEditState(root, name)
	if err != nil {
		return err
	}
	if state.Before != nil {
		return errors.New("an unfinished agent edit needs recovery")
	}
	before, err := readAgentFileSnapshot(root, name)
	if err != nil {
		return err
	}
	existing, err := before.stored(name)
	if err != nil {
		return err
	}
	if (expectedRevision == nil && existing != nil) ||
		(expectedRevision != nil && (existing == nil || existing.Revision != *expectedRevision)) {
		return ErrAgentDefinitionConflict
	}
	if replacement != nil {
		if err = writeStagedAgentFile(root, path.Join(lock, agentDefinitionFile), replacement.JSON, 0644); err != nil {
			return err
		}
		if err = writeStagedAgentFile(root, path.Join(lock, agentPromptFile), replacement.Instructions, 0644); err != nil {
			return err
		}
	}
	state = agentEditState{Version: 1, ID: rand.Text(), Before: &before}
	if err = publishAgentEditState(root, name, state); err != nil {
		return err
	}
	if err = applyAgentEdit(root, name, replacement != nil); err == nil {
		finished := state
		finished.Before = nil
		err = publishAgentEditState(root, name, finished)
	}
	if err == nil {
		return nil
	}
	rollbackErr := rollbackAgentEdit(root, name, state)
	keepLock = rollbackErr != nil
	return errors.Join(err, rollbackErr)
}

// applyAgentEdit publishes staged files or moves the whole removed folder into the guard.
func applyAgentEdit(root *os.Root, name string, replace bool) error {
	lock := agentEditLock(name)
	if !replace {
		return root.Rename(name, path.Join(lock, "removed"))
	}
	if err := ensureAgentDirectory(root, name, 0755); err != nil {
		return err
	}
	if err := root.Rename(path.Join(lock, agentPromptFile), path.Join(name, agentPromptFile)); err != nil {
		return err
	}
	return root.Rename(path.Join(lock, agentDefinitionFile), path.Join(name, agentDefinitionFile))
}

// rollbackAgentEdit restores either the whole removed directory or the exact earlier file bytes.
func rollbackAgentEdit(root *os.Root, name string, state agentEditState) error {
	lock := agentEditLock(name)
	removed := path.Join(lock, "removed")
	exists, err := agentDirectoryExists(root, removed)
	if err != nil {
		return err
	}
	if exists {
		if live, err := agentDirectoryExists(root, name); err != nil || live {
			return errors.Join(ErrAgentDefinitionConflict, err)
		}
		if err := root.Rename(removed, name); err != nil {
			return err
		}
	} else {
		if err = restoreAgentFile(root, lock, path.Join(name, agentPromptFile), state.Before.Instructions); err != nil {
			return err
		}
		if err = restoreAgentFile(root, lock, path.Join(name, agentDefinitionFile), state.Before.Definition); err != nil {
			return err
		}
		if !state.Before.Folder {
			if err = root.Remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	state.Before = nil
	return publishAgentEditState(root, name, state)
}

// restoreAgentFile preserves absent files while restoring existing bytes by atomic rename.
func restoreAgentFile(root *os.Root, lock, destination string, contents *string) error {
	current, err := readOptionalAgentText(root, destination)
	if err != nil {
		return err
	}
	if (contents == nil && current == nil) || (contents != nil && current != nil && *contents == *current) {
		return nil
	}
	if contents == nil {
		return root.Remove(destination)
	}
	stage := path.Join(lock, "restore-"+rand.Text())
	if err := writeStagedAgentFile(root, stage, *contents, 0644); err != nil {
		return err
	}
	return root.Rename(stage, destination)
}

// writeStagedAgentFile writes and flushes an exclusive temporary file under the store root.
func writeStagedAgentFile(root *os.Root, name, contents string, mode fs.FileMode) error {
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	if _, err = file.WriteString(contents); err != nil {
		return errors.Join(err, file.Close())
	}
	return errors.Join(file.Sync(), file.Close())
}

// publishAgentEditState atomically replaces the snapshot marker with a staged JSON record.
func publishAgentEditState(root *os.Root, name string, state agentEditState) error {
	encoded, err := json.Marshal(state)
	if err != nil {
		return err
	}
	stage := path.Join(agentEditLock(name), "state-"+rand.Text())
	if err = writeStagedAgentFile(root, stage, string(encoded), 0600); err != nil {
		return err
	}
	return root.Rename(stage, path.Join(agentEditDirectory, name+".json"))
}

// readAgentEditState loads one complete marker, treating an ordinary checkout as an idle store.
func readAgentEditState(root *os.Root, name string) (agentEditState, error) {
	if exists, err := agentDirectoryExists(root, agentEditDirectory); err != nil || !exists {
		return agentEditState{}, err
	}
	data, err := readAgentFile(root, path.Join(agentEditDirectory, name+".json"))
	if errors.Is(err, fs.ErrNotExist) {
		return agentEditState{}, nil
	}
	if err != nil {
		return agentEditState{}, err
	}
	var state agentEditState
	if err := json.Unmarshal(data, &state); err != nil || state.Version != 1 || state.ID == "" ||
		(state.Before != nil && !state.Before.Folder && (state.Before.Definition != nil || state.Before.Instructions != nil)) {
		return agentEditState{}, errors.New("invalid agent edit marker")
	}
	return state, nil
}

// readAgentFileSnapshot reads an existing physical pair without interpreting an active edit.
func readAgentFileSnapshot(root *os.Root, name string) (agentFileSnapshot, error) {
	folder, err := agentDirectoryExists(root, name)
	if err != nil || !folder {
		return agentFileSnapshot{}, err
	}
	definition, err := readOptionalAgentText(root, path.Join(name, agentDefinitionFile))
	if err != nil {
		return agentFileSnapshot{}, err
	}
	instructions, err := readOptionalAgentText(root, path.Join(name, agentPromptFile))
	return agentFileSnapshot{Folder: true, Definition: definition, Instructions: instructions}, err
}

// readOptionalAgentText distinguishes a missing source file from blank text.
func readOptionalAgentText(root *os.Root, name string) (*string, error) {
	data, err := readAgentFile(root, name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(data) {
		return nil, errors.New("agent source files must be UTF-8")
	}
	value := string(data)
	return &value, nil
}

// stored validates the snapshot as a versioned agent when it has a definition file.
func (snapshot agentFileSnapshot) stored(name string) (*StoredAgentDefinition, error) {
	if snapshot.Definition == nil {
		return nil, nil
	}
	var instructions []byte
	if snapshot.Instructions != nil {
		instructions = []byte(*snapshot.Instructions)
	}
	agent, err := AgentFromFiles(name, []byte(*snapshot.Definition), instructions)
	if err != nil {
		return nil, fmt.Errorf("agent %q: %w", name, err)
	}
	return &agent, nil
}

// listedAgentNames includes an agent being removed until the removal commits.
func listedAgentNames(root *os.Root) ([]string, error) {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return nil, err
	}
	names := map[string]bool{}
	for _, entry := range entries {
		if entry.IsDir() && agentFileName.MatchString(entry.Name()) {
			names[entry.Name()] = true
		}
	}
	if exists, err := agentDirectoryExists(root, agentEditDirectory); err != nil {
		return nil, err
	} else if exists {
		locks, err := fs.ReadDir(root.FS(), agentEditDirectory)
		if err != nil {
			return nil, err
		}
		for _, entry := range locks {
			name, lock := strings.CutSuffix(entry.Name(), ".lock")
			if lock && entry.IsDir() && agentFileName.MatchString(name) {
				names[name] = true
			}
		}
	}
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	slices.Sort(ordered)
	return ordered, nil
}

// agentDirectoryExists rejects symlinks and other non-directory entries in store metadata paths.
func agentDirectoryExists(root *os.Root, name string) (bool, error) {
	info, err := root.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.IsDir() {
		return false, fmt.Errorf("agent path %q must be a directory", name)
	}
	return true, nil
}

// ensureAgentDirectory creates or checks a directory without following a link in its place.
func ensureAgentDirectory(root *os.Root, name string, mode fs.FileMode) error {
	err := root.Mkdir(name, mode)
	if errors.Is(err, fs.ErrExist) {
		exists, check := agentDirectoryExists(root, name)
		if check != nil || exists {
			return check
		}
	}
	return err
}

// agentEditLock names the private guard for a previously validated agent name.
func agentEditLock(name string) string {
	return path.Join(agentEditDirectory, name+".lock")
}
