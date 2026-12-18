package serialization

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"slices"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

// wireEnvelope uses the standard JSON scanner and keeps authored order inside the state.
type wireEnvelope map[string]any

type wireObject struct {
	values map[string]any
	keys   []string
}

// UnmarshalJSON reads a document whose syntax, depth and trailing bytes have already been validated.
func (envelope *wireEnvelope) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	value, err := readWireValue(decoder, -1)
	if err != nil {
		return err
	}
	object, ok := value.(wireObject)
	if !ok {
		return errors.New("serialization envelope must be a JSON object")
	}
	*envelope = object.values
	return nil
}

// boundaryWireValue retains the scalar fields of a record marker at the last allowed level.
type boundaryWireValue struct {
	scalar any
}

// UnmarshalJSON reads a validated scalar or skips a container the depth budget will reject.
func (value *boundaryWireValue) UnmarshalJSON(data []byte) error {
	if data[0] == '[' || data[0] == '{' {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	scalar, err := decoder.Token()
	value.scalar = scalar
	return err
}

// readWireValue retains scalar types and keeps recursive decoding within the state depth budget.
func readWireValue(decoder *json.Decoder, depth int) (any, error) {
	if depth >= maxDepth {
		var value boundaryWireValue
		err := decoder.Decode(&value)
		return value.scalar, err
	}
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('{'):
		return readWireObject(decoder, depth)
	case json.Delim('['):
		values := []any{}
		for decoder.More() {
			value, err := readWireValue(decoder, depth+1)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
		_, err := decoder.Token()
		return values, err
	default:
		return token, nil
	}
}

// readWireObject keeps the first position and last value of a repeated JSON property.
func readWireObject(decoder *json.Decoder, depth int) (wireObject, error) {
	object := wireObject{values: make(map[string]any)}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return wireObject{}, err
		}
		key := token.(string)
		value, err := readWireValue(decoder, depth+1)
		if err != nil {
			return wireObject{}, err
		}
		if _, present := object.values[key]; !present {
			object.keys = append(object.keys, key)
		}
		object.values[key] = value
	}
	if _, err := decoder.Token(); err != nil {
		return wireObject{}, err
	}
	slices.SortStableFunc(object.keys, func(left, right string) int {
		return cmp.Compare(ecmascript.JSONPropertyOrder(left), ecmascript.JSONPropertyOrder(right))
	})
	return object, nil
}
