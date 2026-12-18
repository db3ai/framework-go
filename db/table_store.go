package db

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

// ErrTableDefinitionConflict indicates a stale revision or a current edit of the table set.
var ErrTableDefinitionConflict = errors.New("table definitions changed or are being edited")

const tableDesignEditDirectory = ".db3-table-write.lock"

// StoredTableDefinition ties a validated design to its exact file contents.
type StoredTableDefinition struct {
	Definition TableDefinition `json:"definition"`
	Revision   string          `json:"revision"`
	Path       string          `json:"path"`
}

// FileTableDefinitionStore manages the portable files in an application's db3/tables directory.
type FileTableDefinitionStore struct{ directory string }

// NewFileTableDefinitionStore selects an app-owned table design directory.
func NewFileTableDefinitionStore(directory string) FileTableDefinitionStore {
	return FileTableDefinitionStore{directory: directory}
}

// List reads the design files in filename order. An absent directory has an empty set.
func (store FileTableDefinitionStore) List() ([]StoredTableDefinition, error) {
	root, err := os.OpenRoot(store.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return []StoredTableDefinition{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return listTableDefinitions(root)
}

// Read looks up a table and its revision among the stored design files.
func (store FileTableDefinitionStore) Read(name string) (*StoredTableDefinition, error) {
	all, err := store.List()
	if err != nil {
		return nil, err
	}
	return lookupTableDefinition(all, name), nil
}

// Definitions returns the validated set suitable for model and migration generation.
func (store FileTableDefinitionStore) Definitions() ([]TableDefinition, error) {
	all, err := store.List()
	if err != nil {
		return nil, err
	}
	return normalizeTableSet(excludingTableDefinition(all, ""))
}

// Write commits one validated design. An absent revision is required for a new table.
func (store FileTableDefinitionStore) Write(definition TableDefinition, expectedRevision *string) (result StoredTableDefinition, err error) {
	definition, err = normalizeTableDefinition(definition)
	if err != nil {
		return StoredTableDefinition{}, err
	}
	if err = os.MkdirAll(store.directory, 0755); err != nil {
		return StoredTableDefinition{}, err
	}
	err = store.edit(func(root *os.Root) error {
		all, err := listTableDefinitions(root)
		if err != nil {
			return err
		}
		existing := lookupTableDefinition(all, definition.Name)
		if !matchesTableRevision(existing, expectedRevision) {
			return fmt.Errorf("%s: %w", definition.Name, ErrTableDefinitionConflict)
		}
		if _, err := normalizeTableSet(append(excludingTableDefinition(all, definition.Name), definition)); err != nil {
			return err
		}
		content, err := SerializeTableDefinition(definition)
		if err != nil {
			return err
		}
		file := definition.Name + ".json"
		temporary := tableDesignEditDirectory + "/replacement"
		if err := root.WriteFile(temporary, content, 0644); err != nil {
			return err
		}
		if err := root.Rename(temporary, file); err != nil {
			return err
		}
		result = StoredTableDefinition{Definition: definition, Revision: tableRevision(content), Path: file}
		return nil
	})
	return result, err
}

// Remove deletes the selected revision only when the remaining designs still have valid links.
func (store FileTableDefinitionStore) Remove(name, expectedRevision string) error {
	if !validTableDesignName(name) {
		return fmt.Errorf("invalid table name %q", name)
	}
	return store.edit(func(root *os.Root) error {
		all, err := listTableDefinitions(root)
		if err != nil {
			return err
		}
		existing := lookupTableDefinition(all, name)
		if !matchesTableRevision(existing, &expectedRevision) {
			return fmt.Errorf("%s: %w", name, ErrTableDefinitionConflict)
		}
		if _, err := normalizeTableSet(excludingTableDefinition(all, name)); err != nil {
			return err
		}
		return root.Remove(existing.Path)
	})
}

// edit holds the set-wide guard until validation and the single atomic file change finish.
func (store FileTableDefinitionStore) edit(change func(*os.Root) error) (err error) {
	root, err := os.OpenRoot(store.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return ErrTableDefinitionConflict
	}
	if err != nil {
		return err
	}
	defer root.Close()
	if err := root.Mkdir(tableDesignEditDirectory, 0700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return ErrTableDefinitionConflict
		}
		return err
	}
	defer func() { err = errors.Join(err, root.RemoveAll(tableDesignEditDirectory)) }()
	return change(root)
}

// listTableDefinitions loads file content and verifies that each definition owns its filename.
func listTableDefinitions(root *os.Root) ([]StoredTableDefinition, error) {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return nil, err
	}
	tables := []StoredTableDefinition{}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		if !entry.Type().IsRegular() {
			return nil, fmt.Errorf("%s must be a regular table file", name)
		}
		content, err := root.ReadFile(name)
		if err != nil {
			return nil, err
		}
		definition, err := ParseTableDefinition(content)
		if err != nil {
			return nil, fmt.Errorf("table file %s: %w", name, err)
		}
		if name != definition.Name+".json" {
			return nil, fmt.Errorf("table file %s defines %s; name it %s.json", name, definition.Name, definition.Name)
		}
		tables = append(tables, StoredTableDefinition{Definition: definition, Revision: tableRevision(content), Path: name})
	}
	return tables, nil
}

// lookupTableDefinition returns the current file for a logical table name.
func lookupTableDefinition(all []StoredTableDefinition, name string) *StoredTableDefinition {
	for i := range all {
		if all[i].Definition.Name == name {
			return &all[i]
		}
	}
	return nil
}

// excludingTableDefinition extracts a set of definitions for a prospective add, edit or removal.
func excludingTableDefinition(all []StoredTableDefinition, omitted string) []TableDefinition {
	definitions := make([]TableDefinition, 0, len(all))
	for _, table := range all {
		if table.Definition.Name != omitted {
			definitions = append(definitions, table.Definition)
		}
	}
	return definitions
}

// matchesTableRevision checks creation and replacement without confusing absence and an empty digest.
func matchesTableRevision(existing *StoredTableDefinition, expected *string) bool {
	if existing == nil {
		return expected == nil
	}
	return expected != nil && existing.Revision == *expected
}

// tableRevision hashes the source bytes so independently authored formatting changes affect the revision.
func tableRevision(contents []byte) string {
	digest := sha256.Sum256(contents)
	return hex.EncodeToString(digest[:])
}
