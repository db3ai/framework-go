package serialization_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/serialization"
)

type contractRequest struct{ state any }

// alternateContractRequest can be serialized but has a distinct registered type.
type alternateContractRequest struct{ contractRequest }

// ConstructorState supplies the fixture's portable state without invoking nested encoders.
func (request *contractRequest) ConstructorState() (any, error) { return request.state, nil }

// newContractRequest reconstructs state or rejects the fixture's invalid constructor input.
func newContractRequest(state any) (*contractRequest, error) {
	if state == "reject" {
		return nil, errors.New("fixture constructor refusal")
	}
	return &contractRequest{state}, nil
}

type serializationFixture struct {
	Version      int
	Scalar       serialization.Envelope
	Registration struct {
		Root, Model, Alias string
		InvalidNames       []string
	}
	Records struct {
		Model, ID, Before, After string
		Wire                     json.RawMessage
	}
	Invalid []struct {
		ID, Code, Path string
		Wire           json.RawMessage
	}
	Reserved any
	Limits   struct{ Depth, Nodes, UTF16Units, References int }
}

// readFixture reads the same portable state and failure paths used by Rust and TypeScript.
func readFixture(t *testing.T) serializationFixture {
	t.Helper()
	root := os.Getenv("DB3_CONTRACTS_DIR")
	if root == "" {
		t.Skip("set DB3_CONTRACTS_DIR for the shared serialization contract")
	}
	wire, err := os.ReadFile(filepath.Join(root, "fixtures", "serialization-v1.json"))
	requireSuccess(t, err)
	var fixture serializationFixture
	requireSuccess(t, json.Unmarshal(wire, &fixture))
	if fixture.Version != 1 {
		t.Fatalf("unexpected serialization fixture version %d", fixture.Version)
	}
	return fixture
}

// contractModel defines a reusable record shape with its own model identity.
func contractModel(t *testing.T, table string) *db.Model {
	t.Helper()
	model, err := db.DefineModel(db.ModelOptions{Table: table, Primary: "id", SoftDelete: "deletedAt", Fields: []db.Field{
		db.ULID("id", "id", true),
		db.Text("title", db.TextOptions{Max: 100, Required: true}),
		db.Timestamp("deletedAt", "deleted_at", false, db.ManualTime),
	}})
	requireSuccess(t, err)
	return model
}

// registerSerializer verifies invalid declarations before installing the portable names.
func registerSerializer(t *testing.T, fixture serializationFixture) (*serialization.Serializer, *db.Model) {
	t.Helper()
	model := contractModel(t, "contract_notes")
	service := new(serialization.Serializer)
	for _, name := range fixture.Registration.InvalidNames {
		if serialization.Register(&service.Registry, name, newContractRequest) == nil {
			t.Fatalf("invalid root registration %q was accepted", name)
		}
		if service.Registry.RegisterModel(name, model) == nil {
			t.Fatalf("invalid model registration %q was accepted", name)
		}
	}
	requireSuccess(t, serialization.Register(&service.Registry, fixture.Registration.Root, newContractRequest))
	requireSuccess(t, service.Registry.RegisterModel(fixture.Registration.Model, model))
	return service, model
}

// TestSharedSerializationContract verifies shared wire output, validation, budgets and exact keys.
func TestSharedSerializationContract(t *testing.T) {
	fixture := readFixture(t)
	service, model := registerSerializer(t, fixture)
	// A duplicate declaration behind the canonical name must keep the first constructor.
	requireSuccess(t, serialization.Register(&service.Registry, fixture.Scalar.Name, func(any) (*contractRequest, error) {
		return nil, errors.New("duplicate registration replaced the constructor")
	}))
	requireSuccess(t, service.Registry.RegisterModel(fixture.Records.Model, model))
	if serialization.Register(&service.Registry, fixture.Registration.Alias, newContractRequest) == nil {
		t.Fatal("one root type was registered under two names")
	}
	if serialization.Register(&service.Registry, fixture.Registration.Root, func(state any) (*alternateContractRequest, error) {
		return &alternateContractRequest{contractRequest{state}}, nil
	}) == nil {
		t.Fatal("two root types were registered under the same canonical name")
	}
	if service.Registry.RegisterModel(fixture.Registration.Alias, model) == nil {
		t.Fatal("one model was registered under two names")
	}
	if service.Registry.RegisterModel(fixture.Registration.Model, contractModel(t, "alternate_notes")) == nil {
		t.Fatal("two models were registered under the same canonical name")
	}

	serialized, err := service.Serialize(&contractRequest{fixture.Scalar.State})
	requireSuccess(t, err)
	if !reflect.DeepEqual(serialized, fixture.Scalar) {
		t.Fatalf("scalar envelope differs from the fixture: %#v", serialized)
	}
	wire, err := json.Marshal(serialized)
	requireSuccess(t, err)
	restored, err := service.Deserialize(t.Context(), wire, nil)
	requireSuccess(t, err)
	if !reflect.DeepEqual(restored.(*contractRequest).state, fixture.Scalar.State) {
		t.Fatal("scalar state changed across the durable boundary")
	}
	for _, item := range fixture.Invalid {
		t.Run(item.ID, func(t *testing.T) {
			_, err := service.Deserialize(t.Context(), item.Wire, nil)
			requireFailure(t, err, item.Code, item.Path)
		})
	}
	var refs serialization.Envelope
	requireSuccess(t, json.Unmarshal(fixture.Records.Wire, &refs))
	state := make([]any, fixture.Limits.References+1)
	for index := range state {
		state[index] = refs.State.([]any)[0]
	}
	refs.State = state
	wire, err = json.Marshal(refs)
	requireSuccess(t, err)
	_, err = service.Deserialize(t.Context(), wire, nil)
	requireFailure(t, err, "invalid_payload", "$.state[256]")
	_, err = service.Serialize(&contractRequest{fixture.Reserved})
	requireFailure(t, err, "invalid_value", "$.state.metadata.$platform")
	cycle := map[string]any{}
	cycle["self"] = cycle
	_, err = service.Serialize(&contractRequest{cycle})
	requireFailure(t, err, "circular_reference", "$.state.self")
	_, err = service.Serialize(&contractRequest{make([]any, fixture.Limits.Nodes)})
	requireFailure(t, err, "invalid_value", "$.state")
	_, err = service.Serialize(&contractRequest{strings.Repeat("😀", fixture.Limits.UTF16Units/2+1)})
	requireFailure(t, err, "invalid_value", "$.state")
	checkSavedDiagnostics(t, service, fixture.Limits.Depth)
	checkSavedNumbers(t, service)
	checkSavedOverflow(t, service)
	checkSavedDepth(t, service, fixture)
}

// savedEnvelope wraps literal state without changing its numeric tokens or object order.
func savedEnvelope(state string) []byte {
	return []byte(`{"format":"platform.serialized-object","version":1,"name":"contract.request","state":` + state + `}`)
}

// checkSavedDiagnostics exercises ordered objects, quoted properties and path length through the wire reader.
func checkSavedDiagnostics(t *testing.T, service *serialization.Serializer, depthLimit int) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "serialization-diagnostics-v1.json"))
	requireSuccess(t, err)
	var fixture struct {
		Version            int
		Invalid            []struct{ ID, StateJSON, Path, Code string }
		ConstructorInvalid []struct{ ID, StateJSON, Path, Code string }
		PathBounds         []struct {
			ID, Character, Prefix, Suffix string
			Repeat, ExpectedRepeat        int
		}
		Valid []struct {
			ID, StateJSON string
			Expected      any
		}
	}
	requireSuccess(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unexpected serializer diagnostic fixture version")
	}
	for _, sample := range fixture.Invalid {
		t.Run(sample.ID, func(t *testing.T) {
			_, err := service.Deserialize(t.Context(), savedEnvelope(sample.StateJSON), nil)
			requireFailure(t, err, sample.Code, sample.Path)
		})
	}
	for _, sample := range fixture.ConstructorInvalid {
		t.Run(sample.ID, func(t *testing.T) {
			var state map[string]any
			requireSuccess(t, json.Unmarshal([]byte(sample.StateJSON), &state))
			_, err := service.Serialize(&contractRequest{state})
			requireFailure(t, err, sample.Code, sample.Path)
		})
	}
	for _, sample := range fixture.PathBounds {
		t.Run(sample.ID, func(t *testing.T) {
			wire, err := json.Marshal(map[string]json.RawMessage{strings.Repeat(sample.Character, sample.Repeat): json.RawMessage("-0")})
			requireSuccess(t, err)
			_, err = service.Deserialize(t.Context(), savedEnvelope(string(wire)), nil)
			path := sample.Prefix + strings.Repeat(sample.Character, sample.ExpectedRepeat) + sample.Suffix
			requireFailure(t, err, "invalid_payload", path)
		})
	}
	for _, sample := range fixture.Valid {
		t.Run(sample.ID, func(t *testing.T) {
			value, err := service.Deserialize(t.Context(), savedEnvelope(sample.StateJSON), nil)
			requireSuccess(t, err)
			if got := value.(*contractRequest).state; !reflect.DeepEqual(got, sample.Expected) {
				t.Fatalf("restored state: got %#v, want %#v", got, sample.Expected)
			}
		})
	}
	for _, depth := range []int{depthLimit - 1, depthLimit} {
		raw := strings.Repeat("[", depth) + "null" + strings.Repeat("]", depth)
		restored, err := service.Deserialize(t.Context(), savedEnvelope(raw), nil)
		if depth == depthLimit {
			requireFailure(t, err, "invalid_payload", "$.state"+strings.Repeat("[0]", depthLimit))
			continue
		}
		requireSuccess(t, err)
		state, err := json.Marshal(restored.(*contractRequest).state)
		requireSuccess(t, err)
		if string(state) != raw {
			t.Fatal("valid state below the depth limit was changed")
		}
	}
}

// checkSavedNumbers exercises binary64 round trips and the stricter native integer and record ID checks.
func checkSavedNumbers(t *testing.T, service *serialization.Serializer) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "serialization-numbers-v1.json"))
	requireSuccess(t, err)
	var fixture struct {
		Version  int
		Restored []struct {
			ID, StateJSON string
			Expected      any
		}
		Invalid        []struct{ ID, StateJSON, Path, Code string }
		NativeIntegers []struct {
			Value string
			Exact bool
		}
	}
	requireSuccess(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unexpected serializer number fixture version")
	}
	for _, sample := range fixture.Restored {
		t.Run(sample.ID, func(t *testing.T) {
			value, err := service.Deserialize(t.Context(), savedEnvelope(sample.StateJSON), nil)
			requireSuccess(t, err)
			if got := value.(*contractRequest).state; !reflect.DeepEqual(got, sample.Expected) {
				t.Fatalf("restored state: got %#v, want %#v", got, sample.Expected)
			}
			saved, err := service.Serialize(value)
			requireSuccess(t, err)
			if !reflect.DeepEqual(saved.State, sample.Expected) {
				t.Fatalf("saved state: got %#v, want %#v", saved.State, sample.Expected)
			}
		})
	}
	for _, sample := range fixture.Invalid {
		t.Run(sample.ID, func(t *testing.T) {
			_, err := service.Deserialize(t.Context(), savedEnvelope(sample.StateJSON), nil)
			requireFailure(t, err, sample.Code, sample.Path)
		})
	}
	for _, sample := range fixture.NativeIntegers {
		t.Run("native-"+sample.Value, func(t *testing.T) {
			var value any
			var err error
			if strings.HasPrefix(sample.Value, "-") {
				value, err = strconv.ParseInt(sample.Value, 10, 64)
			} else {
				value, err = strconv.ParseUint(sample.Value, 10, 64)
			}
			requireSuccess(t, err)
			saved, err := service.Serialize(&contractRequest{map[string]any{"value": value}})
			if !sample.Exact {
				requireFailure(t, err, "invalid_value", "$.state.value")
				return
			}
			requireSuccess(t, err)
			expected, err := strconv.ParseFloat(sample.Value, 64)
			requireSuccess(t, err)
			if !reflect.DeepEqual(saved.State, map[string]any{"value": expected}) {
				t.Fatalf("saved state: got %#v, want %v", saved.State, expected)
			}
		})
	}
}

// checkSavedOverflow compares overflow paths and replacement of duplicate fields before SQL.
func checkSavedOverflow(t *testing.T, service *serialization.Serializer) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "serialization-overflow-v1.json"))
	requireSuccess(t, err)
	var fixture struct {
		Version int
		Invalid []struct{ ID, Wire, Code, Path string }
		Valid   []struct {
			ID, Wire string
			State    any
		}
		Malformed []string
	}
	requireSuccess(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unexpected overflow fixture version")
	}
	for _, sample := range fixture.Invalid {
		t.Run(sample.ID, func(t *testing.T) {
			_, err := service.Deserialize(t.Context(), []byte(sample.Wire), nil)
			requireFailure(t, err, sample.Code, sample.Path)
		})
	}
	for _, sample := range fixture.Valid {
		t.Run(sample.ID, func(t *testing.T) {
			result, err := service.Deserialize(t.Context(), []byte(sample.Wire), nil)
			requireSuccess(t, err)
			if state := result.(*contractRequest).state; !reflect.DeepEqual(state, sample.State) {
				t.Fatalf("unexpected restored state: %#v", state)
			}
		})
	}
	for _, input := range fixture.Malformed {
		_, err := service.Deserialize(t.Context(), []byte(input), nil)
		requireFailure(t, err, "invalid_payload", "$")
	}
}

// checkSavedDepth exercises the depth budget through original bytes, including precedence over a later error.
func checkSavedDepth(t *testing.T, service *serialization.Serializer, wireFixture serializationFixture) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(os.Getenv("DB3_CONTRACTS_DIR"), "fixtures", "serialization-depth-v1.json"))
	requireSuccess(t, err)
	var fixture struct {
		Version, Limit, NotesLevels int
		Leaf                        string
		Cases                       []struct {
			ID, Open, Close, PathPart string
			Levels                    int
		}
	}
	requireSuccess(t, json.Unmarshal(data, &fixture))
	if fixture.Version != 1 {
		t.Fatal("unexpected depth fixture version")
	}
	leaf, err := json.Marshal(fixture.Leaf)
	requireSuccess(t, err)
	for _, sample := range fixture.Cases {
		t.Run(sample.ID, func(t *testing.T) {
			nested := strings.Repeat(sample.Open, sample.Levels) + string(leaf) + strings.Repeat(sample.Close, sample.Levels)
			_, err := service.Deserialize(t.Context(), savedEnvelope(nested), nil)
			requireFailure(t, err, "invalid_payload", "$.state"+strings.Repeat(sample.PathPart, fixture.Limit))
		})
	}
	nested := strings.Repeat("[", fixture.NotesLevels) + string(leaf) + strings.Repeat("]", fixture.NotesLevels)
	var references serialization.Envelope
	requireSuccess(t, json.Unmarshal(wireFixture.Records.Wire, &references))
	record, err := json.Marshal(references.State.([]any)[0])
	requireSuccess(t, err)
	reference := strings.Repeat("[", fixture.Limit-2) + string(record) + strings.Repeat("]", fixture.Limit-2)
	_, err = service.Deserialize(t.Context(), savedEnvelope(`{"note":`+reference+`,"branch key":`+nested+`}`), nil)
	requireFailure(t, err, "invalid_payload", `$.state["branch key"]`+strings.Repeat("[0]", fixture.Limit-1))
	_, err = service.Deserialize(t.Context(), savedEnvelope(`{"amount":1e400,"deep":`+nested+`}`), nil)
	requireFailure(t, err, "invalid_payload", "$.state.amount")
	overwritten, err := service.Deserialize(t.Context(), savedEnvelope(`{"value":`+nested+`,"value":`+string(leaf)+`}`), nil)
	requireSuccess(t, err)
	if state := overwritten.(*contractRequest).state; !reflect.DeepEqual(state, map[string]any{"value": fixture.Leaf}) {
		t.Fatalf("unexpected restored state: %#v", state)
	}
	_, err = service.Deserialize(t.Context(), savedEnvelope(nested[:len(nested)-1]), nil)
	requireFailure(t, err, "invalid_payload", "$")
}

// TestSharedSerializationRecords loads the current database row and shares its restored identity.
func TestSharedSerializationRecords(t *testing.T) {
	fixture := readFixture(t)
	service, model := registerSerializer(t, fixture)
	pool := testdb.Open(t, "serialization")
	ctx := t.Context()
	_, err := pool.ExecContext(ctx, "CREATE TABLE contract_notes (id CHAR(26) PRIMARY KEY,title VARCHAR(100) NOT NULL,deleted_at DATETIME(3))")
	requireSuccess(t, err)
	record, err := model.New(pool)
	requireSuccess(t, err)
	requireSuccess(t, record.Set("id", fixture.Records.ID))
	requireSuccess(t, record.Set("title", fixture.Records.Before))
	request := &contractRequest{[]any{record, record}}
	_, err = service.Serialize(request)
	requireFailure(t, err, "unsaved_active_record", "$.state[0]")
	requireSuccess(t, record.Save(ctx))
	envelope, err := service.Serialize(request)
	requireSuccess(t, err)
	wire, err := json.Marshal(envelope)
	requireSuccess(t, err)
	var got, want any
	requireSuccess(t, json.Unmarshal(wire, &got))
	requireSuccess(t, json.Unmarshal(fixture.Records.Wire, &want))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("saved reference did not match the shared wire: %#v", got)
	}
	requireSuccess(t, record.Set("title", fixture.Records.After))
	_, err = service.Serialize(request)
	requireFailure(t, err, "dirty_active_record", "$.state[0]")
	requireSuccess(t, record.Save(ctx))
	restored, err := service.Deserialize(ctx, fixture.Records.Wire, pool)
	requireSuccess(t, err)
	values := restored.(*contractRequest).state.([]any)
	first, second := values[0].(*db.Record), values[1].(*db.Record)
	if title, ok := first.Value("title"); !ok || title != fixture.Records.After || first != second {
		t.Fatal("each occurrence must return the same current record")
	}
	requireSuccess(t, record.Delete(ctx))
	deleted, err := model.Query(pool).OnlyTrashed().Select("id").First(ctx)
	requireSuccess(t, err)
	_, err = service.Serialize(&contractRequest{deleted})
	requireFailure(t, err, "trashed_active_record", "$.state")
	_, err = service.Deserialize(ctx, wire, pool)
	requireFailure(t, err, "active_record_not_found", "$.state[0]")
}

// requireFailure checks the stable error without depending on private cause text.
func requireFailure(t *testing.T, err error, code, path string) {
	t.Helper()
	var failure *serialization.Error
	if !errors.As(err, &failure) || failure.Code != code || failure.Path != path {
		t.Fatalf("expected %s at %s, got %v", code, path, err)
	}
}

// requireSuccess reports the original cause of an unexpected fixture failure.
func requireSuccess(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
