package migrations

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"
)

// SchemaMigrationArtifact binds reviewed SQL to its predecessor and resulting schema.
type SchemaMigrationArtifact struct {
	Format    int       `json:"format"`
	From      string    `json:"from"`
	Snapshot  Snapshot  `json:"snapshot"`
	Migration Migration `json:"migration"`
}

// NewSchemaMigrationArtifact freezes the complete, reviewed plan as one source file.
func NewSchemaMigrationArtifact(plan SchemaPlan, snapshot Snapshot, id string) (SchemaMigrationArtifact, error) {
	hash, err := snapshot.Hash()
	if err != nil {
		return SchemaMigrationArtifact{}, err
	}
	if plan.Report().To != hash {
		return SchemaMigrationArtifact{}, errors.New("migration snapshot differs from its plan")
	}
	migration, err := plan.Migration(id)
	if err != nil {
		return SchemaMigrationArtifact{}, err
	}
	return SchemaMigrationArtifact{Format: 1, From: plan.Report().From, Snapshot: snapshot, Migration: migration}, nil
}

// SchemaMigrationHistory is the ordered immutable source history and its latest logical schema.
type SchemaMigrationHistory struct {
	Snapshot Snapshot
	Steps    []Migration
}

// ReadSchemaMigrationHistory validates every predecessor before returning executable assets.
// The description is part of the checksum. Existing file-designed tables use "table".
func ReadSchemaMigrationHistory(directory string, baseline Snapshot, description string) (SchemaMigrationHistory, error) {
	return ReadSchemaMigrationAssets(os.DirFS(directory), baseline, description)
}

// ReadSchemaMigrationAssets validates a source directory or an embedded feature package with the same lineage rules.
func ReadSchemaMigrationAssets(assets fs.FS, baseline Snapshot, description string) (SchemaMigrationHistory, error) {
	history := SchemaMigrationHistory{Snapshot: baseline}
	if description != "table" && description != "model" {
		return history, errors.New("unknown schema migration source")
	}
	last, err := baseline.Hash()
	if err != nil {
		return history, err
	}
	entries, err := fs.ReadDir(assets, ".")
	if errors.Is(err, fs.ErrNotExist) {
		return history, nil
	}
	if err != nil {
		return history, err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".json") {
			continue
		}
		if !entry.Type().IsRegular() {
			return history, fmt.Errorf("%s must be a regular migration file", name)
		}
		raw, err := fs.ReadFile(assets, name)
		if err != nil {
			return history, err
		}
		artifact, err := parseSchemaMigration(raw)
		if err != nil {
			return history, fmt.Errorf("migration %s: %w", name, err)
		}
		if name != artifact.Migration.ID+".json" || artifact.From != last {
			return history, fmt.Errorf("migration %s does not match its ID or predecessor schema", name)
		}
		next, err := artifact.Snapshot.Hash()
		if err != nil {
			return history, fmt.Errorf("migration %s: %w", name, err)
		}
		step := artifact.Migration
		step.Up[0] = "-- db3 " + description + " schema " + last + " -> " + next + "\n" + step.Up[0]
		history.Steps = append(history.Steps, step)
		history.Snapshot, last = artifact.Snapshot, next
	}
	return history, nil
}

// parseSchemaMigration validates the envelope and preserves the authored SQL statement boundaries.
func parseSchemaMigration(raw []byte) (SchemaMigrationArtifact, error) {
	var artifact SchemaMigrationArtifact
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&artifact); err != nil {
		return artifact, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return artifact, errors.New("expected one migration object")
	}
	step := artifact.Migration
	if artifact.Format != 1 || !migrationID.MatchString(step.ID) ||
		(step.Phase != Expand && step.Phase != Contract) || len(step.Up) == 0 || invalidStatements(step.Up) || invalidStatements(step.Down) {
		return artifact, errors.New("expected a version-one migration with a valid ID, phase and SQL")
	}
	return artifact, nil
}
