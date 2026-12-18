// Command db3-table-plan compiles one Cloud table design transition from standard input.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/db/migrations"
)

const maxRequest = 4 << 20

// request describes a version-one transition from the branch's committed lineage.
type request struct {
	Version  int               `json:"version"`
	ID       string            `json:"id"`
	Previous json.RawMessage   `json:"previous"`
	Current  []json.RawMessage `json:"current"`
	Next     []json.RawMessage `json:"next"`
}

// main uses an offline planner with no application, database or provider environment.
func main() {
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run checks the branch's source before generating an optional additive migration artifact.
func run(in io.Reader, out io.Writer) error {
	input, err := io.ReadAll(io.LimitReader(in, maxRequest+1))
	if err != nil {
		return err
	}
	if len(input) > maxRequest || !json.Valid(input) {
		return errors.New("expected a table plan request up to 4 MiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(input))
	decoder.DisallowUnknownFields()
	var req request
	if err := decoder.Decode(&req); err != nil {
		return err
	}
	if req.Version != 1 || req.Current == nil || req.Next == nil {
		return errors.New("expected version 1 and current and next table arrays")
	}

	previous, err := migrations.NewSnapshot()
	if err != nil {
		return err
	}
	if len(req.Previous) != 0 && !bytes.Equal(req.Previous, []byte("null")) {
		previous, err = migrations.ParseSnapshot(req.Previous)
		if err != nil {
			return err
		}
	}
	current, err := compile(req.Current)
	if err != nil {
		return err
	}
	desired, err := compile(req.Next)
	if err != nil {
		return err
	}
	lineage, err := migrations.PlanSchema(previous, current, migrations.SchemaOptions{})
	if err != nil {
		return err
	}
	if report := lineage.Report(); report.From != report.To {
		return errors.New("branch table designs differ from their reviewed migrations")
	}
	plan, err := migrations.PlanSchema(current, desired, migrations.SchemaOptions{})
	if err != nil {
		return err
	}
	statements, err := plan.Statements()
	if err != nil {
		return err
	}
	result := struct {
		Version  int                        `json:"version"`
		Artifact *db.TableMigrationArtifact `json:"artifact"`
	}{Version: 1}
	if len(statements) != 0 {
		asset, err := db.NewTableMigrationArtifact(plan, desired, req.ID)
		if err != nil {
			return err
		}
		result.Artifact = &asset
	}
	return json.NewEncoder(out).Encode(result)
}

// compile parses portable table definitions through the filesystem format's exact decoder.
func compile(raw []json.RawMessage) (migrations.Snapshot, error) {
	definitions := make([]db.TableDefinition, 0, len(raw))
	for _, file := range raw {
		definition, err := db.ParseTableDefinition(file)
		if err != nil {
			return migrations.Snapshot{}, err
		}
		definitions = append(definitions, definition)
	}
	return db.TableSchema(definitions)
}
