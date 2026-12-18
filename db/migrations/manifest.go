// Package migrations plans and applies immutable, owner-scoped MariaDB migrations.
package migrations

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// Phase declares whether the previous release can use the resulting schema.
// The application reviews the SQL and supplies the label.
type Phase string

const (
	// Expand allows old and new application builds to use the changed schema.
	Expand Phase = "expand"
	// Contract changes compatibility and requires the operator to grant permission.
	Contract Phase = "contract"
)

// Migration is a frozen sequence of authored MariaDB statements.
// Supply each statement separately to preserve statement boundaries and exact bytes.
type Migration struct {
	ID    string   `json:"id"`
	Phase Phase    `json:"phase"`
	Up    []string `json:"up"`
	Down  []string `json:"down,omitempty"`
	// Retired names storage kept for the previous release.
	Retired []SchemaChange `json:"retired,omitempty"`
	// DropsRetired names previously applied retirement steps consumed by this migration.
	DropsRetired []string `json:"dropsRetired,omitempty"`
}

// Step is the public identity used by plans, history and inspected repair.
type Step struct {
	Owner    string `json:"owner"`
	ID       string `json:"id"`
	Phase    Phase  `json:"phase"`
	Checksum string `json:"checksum"`
}

// Set binds immutable migrations and the current minimum schema to one owner.
type Set struct {
	owner      string
	migrations []asset
	tables     []Table
}

// Owner returns the immutable scope used in the database migration ledger.
func (set Set) Owner() string { return set.owner }

// Steps returns the immutable asset identities in execution order.
func (set Set) Steps() []Step {
	steps := make([]Step, len(set.migrations))
	for index, asset := range set.migrations {
		steps[index] = asset.Step
	}
	return steps
}

// TableNames returns the live table requirements declared by this migration owner.
func (set Set) TableNames() []string {
	names := make([]string, 0, len(set.tables))
	for _, table := range set.tables {
		names = append(names, table.Name)
	}
	return names
}

type asset struct {
	Step
	up, down     []string
	retired      []SchemaChange
	dropsRetired []string
}

var ownerName = regexp.MustCompile(`^[a-z][a-z0-9_-]*(/[a-z][a-z0-9_-]*)*$`)
var migrationID = regexp.MustCompile(`^[0-9]{14}_[a-z][a-z0-9_]{0,63}$`)

// EmptySet checks for absent history without adding a migration or creating a ledger entry.
func EmptySet(owner string) (Set, error) {
	if len(owner) > 128 || !ownerName.MatchString(owner) {
		return Set{}, errors.New("an empty migration set requires a valid owner")
	}
	return Set{owner: owner}, nil
}

// Define validates source order and makes private copies of the migration declarations.
func Define(owner string, steps []Migration, tables ...Table) (Set, error) {
	if len(owner) > 128 || !ownerName.MatchString(owner) || len(steps) == 0 {
		return Set{}, errors.New("a migration set requires an owner and at least one migration")
	}
	if err := validateRetirements(steps); err != nil {
		return Set{}, fmt.Errorf("migration owner %s: %w", owner, err)
	}
	set := Set{owner: owner}
	for _, step := range steps {
		if !migrationID.MatchString(step.ID) ||
			(step.Phase != Expand && step.Phase != Contract) ||
			len(step.Up) == 0 || invalidStatements(step.Up) || invalidStatements(step.Down) {
			return Set{}, fmt.Errorf("invalid migration %s/%s", owner, step.ID)
		}
		if len(set.migrations) > 0 && step.ID <= set.migrations[len(set.migrations)-1].ID {
			return Set{}, fmt.Errorf("migration %s/%s is duplicated or out of order", owner, step.ID)
		}
		set.migrations = append(set.migrations, asset{
			Step: Step{Owner: owner, ID: step.ID, Phase: step.Phase, Checksum: fingerprint(owner, step)},
			up:   slices.Clone(step.Up), down: slices.Clone(step.Down),
			retired: slices.Clone(step.Retired), dropsRetired: slices.Clone(step.DropsRetired),
		})
	}
	schema, err := copySchema(tables)
	if err != nil {
		return Set{}, err
	}
	set.tables = schema
	return set, nil
}

// MustDefine is intended for static service declarations validated at process construction.
func MustDefine(owner string, steps []Migration, tables ...Table) Set {
	set, err := Define(owner, steps, tables...)
	if err != nil {
		panic(err)
	}
	return set
}

// invalidStatements rejects empty statements and bytes MariaDB cannot interpret as trusted SQL text.
func invalidStatements(statements []string) bool {
	for _, statement := range statements {
		if strings.TrimSpace(statement) == "" || strings.ContainsRune(statement, 0) || !utf8.ValidString(statement) {
			return true
		}
	}
	return false
}

// fingerprint includes the owner, phase and each authored boundary in the SHA-256 identity.
func fingerprint(owner string, step Migration) string {
	hash := sha256.New()
	hash.Write([]byte("db3-go-migration-v1\x00"))
	writeString := func(value string) {
		hash.Write(binary.BigEndian.AppendUint64(nil, uint64(len(value))))
		hash.Write([]byte(value))
	}
	writeString(owner)
	writeString(step.ID)
	writeString(string(step.Phase))
	for _, direction := range [][]string{step.Up, step.Down} {
		hash.Write(binary.BigEndian.AppendUint64(nil, uint64(len(direction))))
		for _, statement := range direction {
			writeString(statement)
		}
	}
	if len(step.Retired) > 0 || len(step.DropsRetired) > 0 {
		writeString("db3-go-schema-retirement-v1")
		hash.Write(binary.BigEndian.AppendUint64(nil, uint64(len(step.Retired))))
		for _, item := range step.Retired {
			writeString(item.Operation)
			writeString(item.Table)
			writeString(item.Object)
		}
		hash.Write(binary.BigEndian.AppendUint64(nil, uint64(len(step.DropsRetired))))
		for _, id := range step.DropsRetired {
			writeString(id)
		}
	}
	return hex.EncodeToString(hash.Sum(nil))
}
