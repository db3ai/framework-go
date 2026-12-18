package db

import (
	"bytes"
	"cmp"
	"encoding/json"
	"slices"
	"strconv"

	"github.com/db3ai/framework-go/internal/ecmascript"
)

type jsonDocumentProperty struct {
	name  string
	value []byte
	order uint64
}

// normalizeJSONDocument compacts ordered JSON and optionally keeps native number tokens exactly.
func normalizeJSONDocument(raw []byte, keepNumbers bool) (json.RawMessage, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	document, err := appendJSONDocumentValue(nil, decoder, keepNumbers)
	if bytes.Equal(document, []byte("null")) {
		return nil, err
	}
	return document, err
}

// appendJSONDocumentValue encodes the next document value without losing source property order.
func appendJSONDocumentValue(document []byte, decoder *json.Decoder, keepNumbers bool) ([]byte, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch value := token.(type) {
	case json.Delim:
		if value == '{' {
			return appendJSONDocumentObject(document, decoder, keepNumbers)
		}
		document = append(document, '[')
		for index := 0; decoder.More(); index++ {
			if index > 0 {
				document = append(document, ',')
			}
			document, err = appendJSONDocumentValue(document, decoder, keepNumbers)
			if err != nil {
				return nil, err
			}
		}
		_, err = decoder.Token()
		return append(document, ']'), err
	case string:
		return ecmascript.AppendJSONString(document, value), nil
	case json.Number:
		if keepNumbers {
			if value == "-0" {
				return append(document, '0'), nil
			}
			return append(document, value.String()...), nil
		}
		number, err := value.Float64()
		if err != nil {
			return nil, err
		}
		if number == 0 {
			return append(document, '0'), nil
		}
		encoded, err := json.Marshal(number)
		return append(document, encoded...), err
	case bool:
		return strconv.AppendBool(document, value), nil
	default:
		return append(document, "null"...), nil
	}
}

// appendJSONDocumentObject keeps the first position and final value for duplicate properties.
func appendJSONDocumentObject(document []byte, decoder *json.Decoder, keepNumbers bool) ([]byte, error) {
	var properties []jsonDocumentProperty
	positions := map[string]int{}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		name := token.(string)
		value, err := appendJSONDocumentValue(nil, decoder, keepNumbers)
		if err != nil {
			return nil, err
		}
		if position, exists := positions[name]; exists {
			properties[position].value = value
		} else {
			positions[name] = len(properties)
			properties = append(properties, jsonDocumentProperty{name: name, value: value, order: ecmascript.JSONPropertyOrder(name)})
		}
	}
	if _, err := decoder.Token(); err != nil {
		return nil, err
	}
	slices.SortStableFunc(properties, func(left, right jsonDocumentProperty) int {
		return cmp.Compare(left.order, right.order)
	})
	document = append(document, '{')
	for index, property := range properties {
		if index > 0 {
			document = append(document, ',')
		}
		document = ecmascript.AppendJSONString(document, property.name)
		document = append(document, ':')
		document = append(document, property.value...)
	}
	return append(document, '}'), nil
}
