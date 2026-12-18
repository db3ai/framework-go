package db

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf16"
)

var tableDesignName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// TableDefinition is the version-one source document stored under db3/tables.
type TableDefinition struct {
	Version int                    `json:"version"`
	Name    string                 `json:"name"`
	Label   string                 `json:"label,omitempty"`
	Help    string                 `json:"help,omitempty"`
	Display []string               `json:"display,omitempty"`
	Fields  []TableFieldDefinition `json:"fields"`
}

// TableFieldDefinition names a field, its storage behavior, and its editor presentation.
type TableFieldDefinition struct {
	Name     string           `json:"name"`
	Type     string           `json:"type"`
	Label    string           `json:"label,omitempty"`
	Help     string           `json:"help,omitempty"`
	Required bool             `json:"required,omitempty"`
	Choices  []string         `json:"choices,omitempty"`
	Link     *FieldLinkTarget `json:"link,omitempty"`
}

// ParseTableDefinition checks the exact JSON shape and converts it to a normalized design.
func ParseTableDefinition(data []byte) (TableDefinition, error) {
	members, err := tableObject(data, "version", "name", "label", "help", "display", "fields")
	if err != nil {
		return TableDefinition{}, err
	}
	var fields []json.RawMessage
	if err := json.Unmarshal(members["fields"], &fields); err != nil {
		return TableDefinition{}, fmt.Errorf("table field definitions must be a JSON array")
	}
	for i, raw := range fields {
		field, err := tableObject(raw, "name", "type", "label", "help", "required", "choices", "link")
		if err != nil {
			return TableDefinition{}, fmt.Errorf("field %d: %w", i+1, err)
		}
		if link, found := field["link"]; found {
			if _, err := tableObject(link, "table"); err != nil {
				return TableDefinition{}, fmt.Errorf("field %d link: %w", i+1, err)
			}
		}
		if err := optionalTableText(field); err != nil {
			return TableDefinition{}, fmt.Errorf("field %d: %w", i+1, err)
		}
	}
	if err := optionalTableText(members); err != nil {
		return TableDefinition{}, err
	}
	// JSON numbers written as 1.0 have the same version meaning as 1 in TypeScript.
	var version float64
	if err := json.Unmarshal(members["version"], &version); err != nil || version != 1 {
		return TableDefinition{}, fmt.Errorf("table definitions require version 1")
	}
	members["version"] = json.RawMessage("1")
	normalized, err := json.Marshal(members)
	if err != nil {
		return TableDefinition{}, err
	}
	var definition TableDefinition
	if err := json.Unmarshal(normalized, &definition); err != nil {
		return TableDefinition{}, err
	}
	return normalizeTableDefinition(definition)
}

// SerializeTableDefinition emits the tab-indented source format with stable keys and a trailing newline.
func SerializeTableDefinition(definition TableDefinition) ([]byte, error) {
	normalized, err := normalizeTableDefinition(definition)
	if err != nil {
		return nil, err
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetIndent("", "\t")
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(normalized); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

// tableObject rejects unknown and null members while preserving the distinction between absent and present.
func tableObject(raw []byte, keys ...string) (map[string]json.RawMessage, error) {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(raw, &members); err != nil || members == nil {
		return nil, fmt.Errorf("table definitions require a JSON object")
	}
	for key, value := range members {
		if !slices.Contains(keys, key) {
			return nil, fmt.Errorf("unknown table definition key %q", key)
		}
		if bytes.Equal(value, []byte("null")) {
			return nil, fmt.Errorf("table definition key %q has a null value", key)
		}
	}
	return members, nil
}

// optionalTableText ensures that a supplied text value has content, including after trimming.
func optionalTableText(members map[string]json.RawMessage) error {
	for _, key := range []string{"label", "help"} {
		if raw, found := members[key]; found {
			var value string
			if err := json.Unmarshal(raw, &value); err != nil || trimTableText(value) == "" {
				return fmt.Errorf("%s must be a nonempty string", key)
			}
		}
	}
	return nil
}

// normalizeTableDefinition validates data supplied through either JSON or native callers.
func normalizeTableDefinition(definition TableDefinition) (TableDefinition, error) {
	if definition.Version != 1 || !validTableDesignName(definition.Name) {
		return TableDefinition{}, fmt.Errorf("invalid version or name for table %q", definition.Name)
	}
	if definition.Fields == nil || len(definition.Fields) > 100 || len(definition.Display) > 5 {
		return TableDefinition{}, fmt.Errorf("table %q needs up to 100 fields and 5 row labels", definition.Name)
	}
	var err error
	definition.Label, definition.Help, err = tableWords(definition.Label, definition.Help)
	if err != nil {
		return TableDefinition{}, err
	}
	definition.Fields = slices.Clone(definition.Fields)
	definition.Display = slices.Clone(definition.Display)
	names := map[string]bool{"id": true}
	for i, field := range definition.Fields {
		if !validTableDesignName(field.Name) || names[field.Name] {
			return TableDefinition{}, fmt.Errorf("invalid or repeated field %q in table %q", field.Name, definition.Name)
		}
		names[field.Name] = true
		field, err = normalizeTableField(field)
		if err != nil {
			return TableDefinition{}, fmt.Errorf("table %s.%s: %w", definition.Name, field.Name, err)
		}
		definition.Fields[i] = field
	}
	for _, field := range definition.Display {
		if !names[field] {
			return TableDefinition{}, fmt.Errorf("table %s has no row label field %q", definition.Name, field)
		}
	}
	return definition, nil
}

// normalizeTableField validates type-specific configuration without changing field or choice order.
func normalizeTableField(field TableFieldDefinition) (TableFieldDefinition, error) {
	var err error
	field.Label, field.Help, err = tableWords(field.Label, field.Help)
	if err != nil {
		return field, err
	}
	switch field.Type {
	case "text", "longText", "integer", "number", "boolean", "datetime", "email", "url", "json":
	case "choice":
		if len(field.Choices) == 0 {
			return field, fmt.Errorf("a choice field lists its choices")
		}
	case "link":
		if field.Link == nil {
			return field, fmt.Errorf("a linked field names its table")
		}
	default:
		return field, fmt.Errorf("unsupported field type %q", field.Type)
	}
	if field.Link != nil {
		if !validTableDesignName(field.Link.Table) {
			return field, fmt.Errorf("invalid link table %q", field.Link.Table)
		}
		link := *field.Link
		field.Link = &link
	}
	if field.Choices != nil {
		if len(field.Choices) == 0 || len(field.Choices) > 100 {
			return field, fmt.Errorf("a field can list between 1 and 100 choices")
		}
		field.Choices = slices.Clone(field.Choices)
		for i, choice := range field.Choices {
			choice = trimTableText(choice)
			if choice == "" || tableTextLength(choice) > 120 {
				return field, fmt.Errorf("each choice needs between 1 and 120 characters")
			}
			field.Choices[i] = choice
		}
	}
	return field, nil
}

// tableWords normalizes labels and comments using the same limits as a version-one design.
func tableWords(label, help string) (string, string, error) {
	cleanedLabel, cleanedHelp := trimTableText(label), trimTableText(help)
	if (label != "" && cleanedLabel == "") || (help != "" && cleanedHelp == "") ||
		tableTextLength(cleanedLabel) > 120 || tableTextLength(cleanedHelp) > 300 {
		return "", "", fmt.Errorf("a label can contain up to 120 characters and help up to 300")
	}
	return cleanedLabel, cleanedHelp, nil
}

// validTableDesignName checks the portable name grammar and reserves framework table names.
func validTableDesignName(name string) bool {
	return tableDesignName.MatchString(name) && !strings.HasPrefix(name, "db3_")
}

// trimTableText follows JavaScript whitespace handling for authored JSON strings.
func trimTableText(value string) string {
	return strings.TrimFunc(value, func(character rune) bool {
		return character == '\uFEFF' || unicode.IsSpace(character) && character != '\u0085'
	})
}

// tableTextLength measures field lengths in the UTF-16 units used by TypeScript.
func tableTextLength(value string) int {
	return len(utf16.Encode([]rune(value)))
}
