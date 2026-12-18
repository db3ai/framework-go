package flows

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"sort"
	"strings"
)

const flowEditDirectory = ".db3-flow-write.lock"

// ErrDefinitionConflict means the expected revision changed or an edit already owns the source directory.
var ErrDefinitionConflict = errors.New("flow definition changed or is being edited")

// StoredDefinition pairs the portable graph with its path and exact content revision.
type StoredDefinition struct {
	Definition json.RawMessage `json:"definition"`
	Graph      Definition      `json:"-"`
	Revision   string          `json:"revision"`
	Path       string          `json:"path"`
}

// DefinitionWriteOptions controls revision checks and the initial source path.
type DefinitionWriteOptions struct {
	ExpectedRevision string
	CreateOnly       bool
	Path             string
	UniqueName       bool
}

// FileDefinitionStore manages an application's version 2 .flow.json source tree.
type FileDefinitionStore struct {
	directory    string
	maxBytes     int64
	topLevelOnly bool
}

// NewFileDefinitionStore selects the application-owned root containing the graph files.
func NewFileDefinitionStore(directory string) FileDefinitionStore {
	return FileDefinitionStore{directory: directory}
}

// WithMaxBytes bounds file reads and the bytes of a committed graph definition.
func (store FileDefinitionStore) WithMaxBytes(maximum int64) FileDefinitionStore {
	store.maxBytes = maximum
	return store
}

// TopLevelOnly limits the local catalogue and writes to direct children of the root.
func (store FileDefinitionStore) TopLevelOnly() FileDefinitionStore {
	store.topLevelOnly = true
	return store
}

// List reads definitions in name order with their exact file revisions.
func (store FileDefinitionStore) List() ([]StoredDefinition, error) {
	root, err := os.OpenRoot(store.directory)
	if errors.Is(err, fs.ErrNotExist) {
		return []StoredDefinition{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return store.listDefinitions(root)
}

// Read finds a definition by its stable flow ID.
func (store FileDefinitionStore) Read(id string) (*StoredDefinition, error) {
	all, err := store.List()
	if err != nil {
		return nil, err
	}
	return definitionByID(all, id), nil
}

// Write holds the shared directory guard from the revision check through atomic publication.
func (store FileDefinitionStore) Write(source json.RawMessage, options DefinitionWriteOptions) (stored StoredDefinition, err error) {
	if store.maxBytes > 0 && int64(len(source)) > store.maxBytes {
		return stored, errors.New("flow definition exceeds its source byte limit")
	}
	definition, err := parseDefinition(source)
	if err != nil {
		return stored, err
	}
	if err := os.MkdirAll(store.directory, 0755); err != nil {
		return stored, err
	}
	root, err := os.OpenRoot(store.directory)
	if err != nil {
		return stored, err
	}
	defer root.Close()
	if err := root.Mkdir(flowEditDirectory, 0700); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return stored, ErrDefinitionConflict
		}
		return stored, err
	}
	defer func() { err = errors.Join(err, root.RemoveAll(flowEditDirectory)) }()
	return store.writeDefinition(root, source, definition, options)
}

// writeDefinition checks the expected revision and preserves a definition's existing path.
func (store FileDefinitionStore) writeDefinition(root *os.Root, source json.RawMessage, definition Definition, options DefinitionWriteOptions) (StoredDefinition, error) {
	all, err := store.listDefinitions(root)
	if err != nil {
		return StoredDefinition{}, err
	}
	existing := definitionByID(all, definition.ID)
	if options.CreateOnly && existing != nil || options.ExpectedRevision != "" && (existing == nil || existing.Revision != options.ExpectedRevision) {
		return StoredDefinition{}, ErrDefinitionConflict
	}
	target := options.Path
	if existing != nil {
		target = existing.Path
	} else if target == "" {
		target = definition.Name + ".flow.json"
	}
	target, err = normalizeDefinitionPath(target)
	if err != nil {
		return StoredDefinition{}, err
	}
	if store.topLevelOnly && strings.Contains(target, "/") {
		return StoredDefinition{}, errors.New("flow definitions belong directly in the configured root")
	}
	for _, record := range all {
		if record.Graph.ID != definition.ID && (record.Path == target || options.UniqueName && record.Graph.Name == definition.Name) {
			return StoredDefinition{}, ErrDefinitionConflict
		}
	}
	if err := prepareDefinitionPath(root, target); err != nil {
		return StoredDefinition{}, err
	}
	contents, err := serializeDefinition(source, definition.Layout)
	if err != nil {
		return StoredDefinition{}, err
	}
	if store.maxBytes > 0 && int64(len(contents)) > store.maxBytes {
		return StoredDefinition{}, errors.New("flow definition exceeds its source byte limit")
	}
	stage := flowEditDirectory + "/replacement"
	if err := root.WriteFile(stage, contents, 0644); err != nil {
		return StoredDefinition{}, err
	}
	if err := root.Rename(stage, target); err != nil {
		return StoredDefinition{}, err
	}
	return StoredDefinition{Definition: bytes.Clone(source), Graph: definition, Path: target, Revision: definitionRevision(contents)}, nil
}

// listDefinitions walks ordinary flow files, rejecting duplicate stable IDs in the source set.
func (store FileDefinitionStore) listDefinitions(root *os.Root) ([]StoredDefinition, error) {
	definitions := []StoredDefinition{}
	seen := make(map[string]bool)
	err := fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && path != "." && (store.topLevelOnly || entry.Name() == flowEditDirectory) {
			return fs.SkipDir
		}
		if !entry.Type().IsRegular() || !strings.HasSuffix(path, ".flow.json") {
			return nil
		}
		contents, err := readDefinitionFile(root, path, store.maxBytes)
		if err != nil {
			return err
		}
		definition, err := parseDefinition(contents)
		if err != nil {
			return fmt.Errorf("flow file %q: %w", path, err)
		}
		if seen[definition.ID] {
			return fmt.Errorf("flow definition id %q is duplicated", definition.ID)
		}
		seen[definition.ID] = true
		definitions = append(definitions, StoredDefinition{Definition: contents, Graph: definition, Path: path, Revision: definitionRevision(contents)})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.SliceStable(definitions, func(left, right int) bool {
		return definitions[left].Graph.Name < definitions[right].Graph.Name
	})
	return definitions, nil
}

// readDefinitionFile reads one local source under its store's optional byte budget.
func readDefinitionFile(root *os.Root, path string, maximum int64) ([]byte, error) {
	if maximum <= 0 || maximum == math.MaxInt64 {
		return root.ReadFile(path)
	}
	file, err := root.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	contents, err := io.ReadAll(io.LimitReader(file, maximum+1))
	if err == nil && int64(len(contents)) > maximum {
		return nil, fmt.Errorf("flow definition %q exceeds its source byte limit", path)
	}
	return contents, err
}

// definitionByID selects the matching immutable flow identity from a checked source set.
func definitionByID(definitions []StoredDefinition, id string) *StoredDefinition {
	for index, stored := range definitions {
		if stored.Graph.ID == id {
			return &definitions[index]
		}
	}
	return nil
}

// parseDefinition checks the source envelope and keeps the native graph available to the compiler.
func parseDefinition(contents []byte) (Definition, error) {
	var definition Definition
	if err := json.Unmarshal(contents, &definition); err != nil || definition.SchemaVersion != 2 ||
		definition.ID == "" || definition.Name == "" || definition.Steps == nil || definition.Edges == nil {
		return Definition{}, fmt.Errorf("expected a version 2 definition with an id, name, steps and edges")
	}
	return definition, nil
}

// normalizeDefinitionPath accepts portable relative .flow.json paths and removes aliases.
func normalizeDefinitionPath(path string) (string, error) {
	path = strings.ReplaceAll(path, "\\", "/")
	if strings.HasPrefix(path, "/") || strings.ContainsRune(path, '\x00') {
		return "", fmt.Errorf("flow definition path must be a safe relative path")
	}
	parts := []string{}
	for _, name := range strings.Split(path, "/") {
		if name == ".." || name == flowEditDirectory || len(parts) == 0 && hasDrivePrefix(name) {
			return "", fmt.Errorf("flow definition path must be a safe relative path")
		}
		if name != "" && name != "." {
			parts = append(parts, name)
		}
	}
	path = strings.Join(parts, "/")
	if !strings.HasSuffix(path, ".flow.json") {
		return "", fmt.Errorf("flow definition files end with .flow.json")
	}
	return path, nil
}

// hasDrivePrefix recognizes the Windows drive-letter syntax on every platform.
func hasDrivePrefix(name string) bool {
	return len(name) >= 2 && name[1] == ':' && (name[0] >= 'a' && name[0] <= 'z' || name[0] >= 'A' && name[0] <= 'Z')
}

// prepareDefinitionPath creates ordinary parent directories and refuses an occupied non-file path.
func prepareDefinitionPath(root *os.Root, target string) error {
	parts := strings.Split(target, "/")
	for index := 1; index < len(parts); index++ {
		parent := strings.Join(parts[:index], "/")
		if err := root.Mkdir(parent, 0755); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		info, err := root.Lstat(parent)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("a flow definition parent must be a regular directory")
		}
	}
	info, err := root.Lstat(target)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("a flow definition must be a regular file")
	}
	return nil
}

// serializeDefinition orders top-level sections and preserves the authored nested values and step order.
func serializeDefinition(source json.RawMessage, layout map[string][2]float64) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(source, &fields); err != nil {
		return nil, err
	}
	if layout != nil {
		rounded := make(map[string][2]float64, len(layout))
		for key, position := range layout {
			rounded[key] = [2]float64{roundCanvas(position[0]), roundCanvas(position[1])}
		}
		encoded, err := json.Marshal(rounded)
		if err != nil {
			return nil, err
		}
		fields["layout"] = encoded
	}
	var ordered bytes.Buffer
	ordered.WriteByte('{')
	for _, key := range []string{"schemaVersion", "id", "name", "title", "description", "inputs", "outputs", "triggers", "steps", "edges", "layout"} {
		if value, present := fields[key]; present {
			if ordered.Len() > 1 {
				ordered.WriteByte(',')
			}
			fmt.Fprintf(&ordered, "%q:", key)
			ordered.Write(value)
		}
	}
	ordered.WriteByte('}')
	var contents bytes.Buffer
	if err := json.Indent(&contents, ordered.Bytes(), "", "\t"); err != nil {
		return nil, err
	}
	contents.WriteByte('\n')
	return contents.Bytes(), nil
}

// roundCanvas breaks half-way ties toward positive infinity for portable layout coordinates.
func roundCanvas(value float64) float64 {
	whole := math.Floor(value)
	if value-whole >= 0.5 {
		return whole + 1
	}
	return whole
}

// definitionRevision hashes the exact saved file rather than a parsed graph.
func definitionRevision(contents []byte) string {
	digest := sha256.Sum256(contents)
	return hex.EncodeToString(digest[:])
}
