package serialization

import (
	"cmp"
	"encoding/json"
	"maps"
	"math"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/ecmascript"
)

const (
	maxDepth       = 64
	maxNodes       = 20_000
	maxUnits       = 4_000_000
	maxReferences  = 256
	maxSafeInteger = 9_007_199_254_740_991
	maxPathUnits   = 500
)

var pathKey = regexp.MustCompile(`^[A-Za-z_$][A-Za-z0-9_$]*$`)

// reference is the wire form of a registered model and its primary key.
type reference struct {
	Marker string `json:"$platform"`
	Name   string `json:"model"`
	ID     any    `json:"id"`
}

type container struct {
	pointer uintptr
	kind    reflect.Kind
	length  int
}

type traversal struct {
	registry   *Registry
	operation  string
	ancestors  map[container]bool
	nodes      int
	units      int
	references int
	lookups    recordLookups
}

// state copies canonical values and checks the shared limits before any model lookup.
func (walk *traversal) state(value any, path string, depth int) (any, error) {
	walk.nodes++
	if depth >= maxDepth || walk.nodes > maxNodes {
		return nil, walk.invalid(path)
	}
	switch value := value.(type) {
	case nil, bool:
		return value, nil
	case string:
		walk.units += ecmascript.UTF16Length(value)
		if walk.units > maxUnits || !utf8.ValidString(value) {
			return nil, walk.invalid(path)
		}
		return value, nil
	case []any:
		return walk.array(value, path, depth)
	case map[string]any:
		return walk.object(value, nil, path, depth)
	case wireObject:
		return walk.object(value.values, value.keys, path, depth)
	case *db.Record:
		return walk.encodeRecord(value, path)
	}
	if number, numeric := jsonNumber(value); numeric {
		if !validNumber(number) {
			return nil, walk.invalid(path)
		}
		return number, nil
	}
	if walk.operation == "serialize" {
		return nil, newError(walk.operation, "unsupported_type", path, nil)
	}
	return nil, walk.invalid(path)
}

// array clones a dense container while enforcing the total node budget.
func (walk *traversal) array(value []any, path string, depth int) (any, error) {
	if value == nil {
		return nil, nil
	}
	if len(value) > maxNodes-walk.nodes {
		return nil, walk.invalid(path)
	}
	key := container{pointer: reflect.ValueOf(value).Pointer(), kind: reflect.Slice, length: len(value)}
	if err := walk.enter(key, path); err != nil {
		return nil, err
	}
	defer delete(walk.ancestors, key)
	result := make([]any, len(value))
	for index, child := range value {
		item, err := walk.state(child, indexPath(path, index), depth+1)
		if err != nil {
			return nil, err
		}
		result[index] = item
	}
	return result, nil
}

// object checks keys before traversing child state or interpreting the reserved marker.
func (walk *traversal) object(value map[string]any, orderedKeys []string, path string, depth int) (any, error) {
	if value == nil {
		return nil, nil
	}
	if len(value) > maxNodes-walk.nodes {
		return nil, walk.invalid(path)
	}
	for key := range value {
		walk.units += ecmascript.UTF16Length(key)
		if walk.units > maxUnits || !utf8.ValidString(key) {
			return nil, walk.invalid(path)
		}
	}
	if _, marked := value[referenceKey]; marked {
		if walk.operation == "serialize" {
			return nil, walk.invalid(propertyPath(path, referenceKey))
		}
		return walk.validateReference(value, path)
	}
	key := container{pointer: reflect.ValueOf(value).Pointer(), kind: reflect.Map}
	if err := walk.enter(key, path); err != nil {
		return nil, err
	}
	defer delete(walk.ancestors, key)
	result := make(map[string]any, len(value))
	if orderedKeys == nil {
		orderedKeys = objectKeys(value)
	}
	for _, property := range orderedKeys {
		item, err := walk.state(value[property], propertyPath(path, property), depth+1)
		if err != nil {
			return nil, err
		}
		result[property] = item
	}
	return result, nil
}

// enter tracks active containers so repeated values copy normally and cycles fail.
func (walk *traversal) enter(key container, path string) error {
	if walk.ancestors != nil {
		if walk.ancestors[key] {
			return newError(walk.operation, "circular_reference", path, nil)
		}
		walk.ancestors[key] = true
	}
	return nil
}

// encodeRecord reduces one registered, clean, live record to a logical identity.
func (walk *traversal) encodeRecord(record *db.Record, path string) (any, error) {
	if err := walk.countReference(path); err != nil {
		return nil, err
	}
	if record == nil || record.Model() == nil {
		return nil, walk.invalid(path)
	}
	model := record.Model()
	name := walk.registry.modelName(model)
	if name == "" {
		return nil, newError(walk.operation, "unregistered_model", path, nil)
	}
	if !record.Persisted() {
		return nil, newError(walk.operation, "unsaved_active_record", path, nil)
	}
	id, valid := primaryKey(record.Key())
	if !valid {
		return nil, walk.invalid(propertyPath(path, "id"))
	}
	if record.Dirty() {
		return nil, newError(walk.operation, "dirty_active_record", path, nil)
	}
	if model.UsesSoftDeletes() {
		trashed, err := record.Trashed()
		if err != nil {
			return nil, walk.invalid(path)
		}
		if trashed {
			return nil, newError(walk.operation, "trashed_active_record", path, nil)
		}
	}
	return reference{Marker: referenceType, Name: name, ID: id}, nil
}

// validateReference resolves the model allowlist and checks the ID without querying it.
func (walk *traversal) validateReference(value map[string]any, path string) (any, error) {
	if err := walk.countReference(path); err != nil {
		return nil, err
	}
	if !hasKeys(value, referenceKey, "model", "id") {
		return nil, walk.invalid(path)
	}
	if value[referenceKey] != referenceType {
		return nil, walk.invalid(propertyPath(path, referenceKey))
	}
	name, valid := value["model"].(string)
	if !valid {
		return nil, walk.invalid(propertyPath(path, "model"))
	}
	model := walk.registry.model(name)
	if model == nil {
		return nil, newError(walk.operation, "unregistered_model", propertyPath(path, "model"), nil)
	}
	id, valid := primaryKey(value["id"])
	if !valid {
		return nil, walk.invalid(propertyPath(path, "id"))
	}
	return walk.lookups.add(name, model, id, path), nil
}

// countReference applies the lookup fan-out budget before reading any records.
func (walk *traversal) countReference(path string) error {
	walk.references++
	if walk.references > maxReferences {
		return walk.invalid(path)
	}
	return nil
}

// invalid distinguishes unsupported exported state from a bad durable payload.
func (walk *traversal) invalid(path string) error {
	code := "invalid_value"
	if walk.operation == "deserialize" {
		code = "invalid_payload"
	}
	return newError(walk.operation, code, path, nil)
}

// primaryKey keeps textual and numeric identities distinct and representable in JavaScript.
func primaryKey(value any) (any, bool) {
	if text, ok := value.(string); ok {
		return text, text != "" && utf8.ValidString(text)
	}
	number, ok := jsonNumber(value)
	if !ok || !validNumber(number) || math.Trunc(number) != number || math.Abs(number) > maxSafeInteger {
		return nil, false
	}
	return int64(number), true
}

// jsonNumber compares Go numeric values in the shared binary64 number domain.
// Native integers must survive conversion before they can cross the JSON boundary.
func jsonNumber(input any) (float64, bool) {
	if text, ok := input.(json.Number); ok {
		number, err := text.Float64()
		if err != nil || !json.Valid([]byte(text)) {
			return math.NaN(), true
		}
		return number, true
	}
	value := reflect.ValueOf(input)
	switch value.Kind() {
	case reflect.Float32, reflect.Float64:
		return value.Float(), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		number := float64(value.Int())
		if int64(number) == value.Int() {
			return number, true
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		number := float64(value.Uint())
		if number < 1<<64 && uint64(number) == value.Uint() {
			return number, true
		}
	default:
		return 0, false
	}
	return math.NaN(), true
}

// validNumber rejects values that cannot survive a JSON round trip in every edition.
func validNumber(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && (value != 0 || !math.Signbit(value))
}

// objectKeys visits numeric array indices first, then sorts ordinary map keys lexically.
func objectKeys(value map[string]any) []string {
	return slices.SortedFunc(maps.Keys(value), func(left, right string) int {
		rank := cmp.Compare(ecmascript.JSONPropertyOrder(left), ecmascript.JSONPropertyOrder(right))
		return cmp.Or(rank, cmp.Compare(left, right))
	})
}

// indexPath addresses an element of the current array.
func indexPath(path string, index int) string {
	return pathFragment(path + "[" + strconv.Itoa(index) + "]")
}

// propertyPath uses dot notation for simple names and quoted keys for the rest.
func propertyPath(path, key string) string {
	simple := pathKey.MatchString(key)
	key = pathFragment(key)
	if simple {
		return pathFragment(path + "." + key)
	}
	return pathFragment(path + "[" + string(ecmascript.AppendJSONString(nil, key)) + "]")
}

// pathFragment keeps enough of the path to detect overflow without splitting a Unicode character.
func pathFragment(path string) string {
	return ecmascript.UTF16Prefix(path, maxPathUnits+2)
}

// boundedPath adds an ellipsis only when the original path exceeds the diagnostic limit.
func boundedPath(path string) string {
	if len(ecmascript.UTF16Prefix(path, maxPathUnits)) == len(path) {
		return path
	}
	return ecmascript.UTF16Prefix(path, maxPathUnits-1) + "…"
}
