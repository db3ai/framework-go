package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
)

// FieldSettingsTable is the application database table read by the Cloud Database view.
const FieldSettingsTable = "db3_tables"

// FieldSettingType identifies a control supported by the Cloud Database view.
type FieldSettingType string

const (
	FieldSettingText     FieldSettingType = "text"
	FieldSettingLongText FieldSettingType = "longText"
	FieldSettingNumber   FieldSettingType = "number"
	FieldSettingBoolean  FieldSettingType = "boolean"
	FieldSettingDatetime FieldSettingType = "datetime"
	FieldSettingChoice   FieldSettingType = "choice"
	FieldSettingEmail    FieldSettingType = "email"
	FieldSettingURL      FieldSettingType = "url"
	FieldSettingLink     FieldSettingType = "link"
	FieldSettingJSON     FieldSettingType = "json"
)

// FieldSetting describes one physical column without including data, defaults or connection details.
type FieldSetting struct {
	Label   string           `json:"label,omitempty"`
	Type    FieldSettingType `json:"type,omitempty"`
	Choices []string         `json:"choices,omitzero"`
	Link    *FieldLinkTarget `json:"link,omitempty"`
}

// FieldLinkTarget names the model table pointed to by a link field.
type FieldLinkTarget struct {
	Table string `json:"table"`
}

// TableFieldSettings tells Cloud which columns identify a row and how to present its fields.
type TableFieldSettings struct {
	Display []string                `json:"display,omitempty"`
	Fields  map[string]FieldSetting `json:"fields"`
}

// clone gives definitions and callers independent ownership of settings collections.
func (setting FieldSetting) clone() FieldSetting {
	setting.Choices = slices.Clone(setting.Choices)
	if setting.Link != nil {
		link := *setting.Link
		setting.Link = &link
	}
	return setting
}

// WithLabel supplies a human-readable name for the column while keeping its field type.
func (field Field) WithLabel(label string) Field {
	field.Settings.Label = label
	return field
}

// WithoutSettings omits presentation for a field that holds private or opaque data.
func (field Field) WithoutSettings() Field {
	field.omitSettings = true
	return field
}

// CollectFieldSettings projects the model's public metadata without loading records or binding a field.
func CollectFieldSettings(model *Model) (TableFieldSettings, error) {
	if model == nil {
		return TableFieldSettings{}, errors.New("cannot collect field settings for a nil model")
	}
	settings := TableFieldSettings{Fields: make(map[string]FieldSetting)}
	for _, field := range model.fields {
		if field.omitSettings || field.vector != nil {
			continue
		}
		setting := field.Settings.clone()
		setting.Label = strings.TrimSpace(setting.Label)
		if field.link != nil {
			target, err := field.link.targetModel()
			if err != nil {
				return TableFieldSettings{}, err
			}
			setting.Type = FieldSettingLink
			setting.Link = &FieldLinkTarget{Table: target.table}
		}
		settings.Fields[field.Column] = setting
	}
	for _, name := range model.labelFields {
		if index, found := model.index[name]; found {
			column := model.fields[index].Column
			if _, visible := settings.Fields[column]; visible {
				settings.Display = append(settings.Display, column)
				if len(settings.Display) == 5 {
					break
				}
			}
		}
	}
	return settings, nil
}

// WriteFieldSettings refreshes code-owned settings after schema changes. Rows for other tables are preserved.
func WriteFieldSettings(ctx context.Context, pool *sql.DB, models ...*Model) (int, error) {
	if len(models) == 0 {
		return 0, nil
	}
	values := make([]string, 0, len(models))
	parameters := make([]any, 0, len(models)*2)
	for _, model := range models {
		settings, err := CollectFieldSettings(model)
		if err != nil {
			return 0, err
		}
		definition, err := json.Marshal(settings)
		if err != nil {
			return 0, err
		}
		values = append(values, "(?,'code',?,CURRENT_TIMESTAMP)")
		parameters = append(parameters, model.table, string(definition))
	}
	if _, err := pool.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS db3_tables (
		name VARCHAR(64) NOT NULL PRIMARY KEY,
		owner VARCHAR(10) NOT NULL,
		definition LONGTEXT NOT NULL,
		updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
	) DEFAULT CHARSET=utf8mb4 ENGINE=InnoDB`); err != nil {
		return 0, err
	}
	_, err := pool.ExecContext(ctx, `INSERT INTO db3_tables (name,owner,definition,updated_at) VALUES `+
		strings.Join(values, ",")+` ON DUPLICATE KEY UPDATE owner=VALUES(owner),definition=VALUES(definition),updated_at=VALUES(updated_at)`, parameters...)
	if err != nil {
		return 0, err
	}
	return len(models), nil
}
