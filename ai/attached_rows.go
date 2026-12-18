package ai

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"unicode/utf16"

	"github.com/db3ai/framework-go/media"
)

const readAttachedRowsName = "read_attached_rows"
const maxAttachedRows = 200

// AttachedRowsReader reauthorizes a managed file and reads a bounded page within the application's scope.
type AttachedRowsReader func(context.Context, string, media.RowsInput) (media.File, media.Rows, error)

type attachedRows struct {
	read  AttachedRowsReader
	files map[string]bool
}

// newAttachedRows allocates a run-local allowlist only if the application enabled the reader and the run starts with files.
func newAttachedRows(read AttachedRowsReader, history []Message) *attachedRows {
	if read == nil {
		return nil
	}
	rows := &attachedRows{read: read, files: make(map[string]bool)}
	rows.include(history)
	if len(rows.files) == 0 {
		return nil
	}
	return rows
}

// include admits only files from committed user messages in the current conversation.
func (rows *attachedRows) include(messages []Message) {
	for _, message := range messages {
		if message.Role == "user" {
			for _, id := range message.Files {
				rows.files[id] = true
			}
		}
	}
}

// tool describes the portable spreadsheet page API and allows safe re-reading after interrupted delivery.
func (rows *attachedRows) tool() Tool {
	return Tool{
		Title: "Read spreadsheet rows",
		ToolDefinition: ToolDefinition{
			Name:        readAttachedRowsName,
			Description: "Reads up to 200 rows of a CSV, TSV or Excel file attached to this conversation. Excel formulas return saved results and dates return day numbers.",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"file":{"type":"string","maxLength":40},"sheet":{"type":["string","null"],"maxLength":200},"from":{"type":"integer","minimum":1},"count":{"type":"integer","minimum":1,"maximum":200}},"required":["file","sheet","from","count"],"additionalProperties":false}`),
		},
		Call: rows.page,
		// A retry reauthorizes the same immutable object and has no external effects.
		Recover: func(ctx context.Context, call ToolCall) (any, error) {
			return rows.page(ctx, call.Argument)
		},
	}
}

// page checks the conversation allowlist before calling the application and returns the portable model result.
func (rows *attachedRows) page(ctx context.Context, raw json.RawMessage) (any, error) {
	var arguments struct {
		File  *string
		Sheet json.RawMessage
		From  int
		Count int
	}
	var sheet *string
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&arguments) != nil || arguments.File == nil || len(utf16.Encode([]rune(*arguments.File))) > 40 ||
		len(arguments.Sheet) == 0 || json.Unmarshal(arguments.Sheet, &sheet) != nil ||
		(sheet != nil && len(utf16.Encode([]rune(*sheet))) > 200) ||
		arguments.From < 1 || arguments.Count < 1 || arguments.Count > maxAttachedRows {
		return map[string]string{"error": "Invalid spreadsheet page."}, nil
	}
	if sheet != nil && *sheet == "" {
		sheet = nil
	}
	if !rows.files[*arguments.File] {
		return map[string]string{"error": "No file with that id is attached to this conversation."}, nil
	}
	file, page, err := rows.read(ctx, *arguments.File, media.RowsInput{Sheet: sheet, From: arguments.From, Count: arguments.Count})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var unknownSheet *media.UnknownSheetError
		switch {
		case errors.Is(err, sql.ErrNoRows), errors.Is(err, media.ErrSpreadsheetFormat):
			return map[string]string{"error": "That file is not a CSV, TSV or Excel file, or it was deleted."}, nil
		case errors.As(err, &unknownSheet), errors.Is(err, media.ErrSpreadsheetLimit):
			return map[string]string{"error": err.Error()}, nil
		default:
			return map[string]string{"error": "The spreadsheet rows could not be read."}, nil
		}
	}
	table := make([][]any, 0, len(page.Rows))
	for _, row := range page.Rows {
		cells := make([]any, 1, len(row.Cells)+1)
		cells[0] = row.Row
		for _, cell := range row.Cells {
			cells = append(cells, cell)
		}
		table = append(table, cells)
	}
	output := map[string]any{"file": file.Name, "rows": table, "more": page.More}
	if len(page.Sheets) != 0 {
		output["sheet"] = page.Sheet
		output["sheets"] = page.Sheets
	}
	encoded, err := json.Marshal(output)
	if err != nil || len(encoded) > maxToolResultBytes {
		return map[string]string{"error": "The spreadsheet page is too large. Request fewer rows."}, nil
	}
	return json.RawMessage(encoded), nil
}

// hasAttachedRowsTool controls whether the provider receives a spreadsheet-reading hint with its file ID.
func hasAttachedRowsTool(tools []ToolDefinition) bool {
	for _, tool := range tools {
		if tool.Name == readAttachedRowsName {
			return true
		}
	}
	return false
}
