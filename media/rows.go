package media

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

const spreadsheetXLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
const maxSpreadsheetColumns = 16_384
const maxSpreadsheetRowBytes = 1 << 20
const maxSpreadsheetPageBytes = 4 << 20

// ErrSpreadsheetFormat identifies a managed file that has no supported row reader.
var ErrSpreadsheetFormat = errors.New("the managed file is not a CSV, TSV or Excel workbook")

// ErrSpreadsheetLimit identifies a spreadsheet or page that exceeds its read budget.
var ErrSpreadsheetLimit = errors.New("spreadsheet read exceeds its byte or column limit")

// UnknownSheetError reports the available worksheet names in an authorized workbook.
type UnknownSheetError struct {
	Name   string
	Sheets []string
}

// Error formats the available worksheet names without exposing storage or archive paths.
func (err *UnknownSheetError) Error() string {
	return fmt.Sprintf("There is no sheet named %s. Sheets: %s.", err.Name, strings.Join(err.Sheets, ", "))
}

// RowsInput selects a one-based page and an optional workbook sheet.
type RowsInput struct {
	Sheet *string
	From  int
	Count int
}

// SpreadsheetRow identifies the original row and preserves each cell as text.
type SpreadsheetRow struct {
	Row   int      `json:"row"`
	Cells []string `json:"cells"`
}

// Rows is the portable spreadsheet page, including whether another row follows it.
type Rows struct {
	Sheets []string         `json:"sheets"`
	Sheet  *string          `json:"sheet"`
	Rows   []SpreadsheetRow `json:"rows"`
	More   bool             `json:"more"`
}

// IsSpreadsheet reports whether the local reader can page through this managed MIME type.
func IsSpreadsheet(mimeType string) bool {
	switch mimeType {
	case "text/csv", "text/tab-separated-values", spreadsheetXLSX:
		return true
	default:
		return false
	}
}

// ReadRows reads one page from a ready file in the authorized media library.
func (manager *Manager) ReadRows(ctx context.Context, library Library, id string, input RowsInput) (Rows, error) {
	_, rows, err := manager.ReadNamedRows(ctx, library, id, input)
	return rows, err
}

// ReadNamedRows returns the immutable file metadata used for the same authorized row read.
func (manager *Manager) ReadNamedRows(ctx context.Context, library Library, id string, input RowsInput) (File, Rows, error) {
	file, reader, err := manager.Open(ctx, library, id)
	if err != nil {
		return File{}, Rows{}, err
	}
	defer reader.Close()
	page, err := ReadSpreadsheetRows(ctx, reader, file.MIMEType, input)
	return file, page, err
}

// appendSpreadsheetRow accounts for cell data and its representation before retaining a page.
func appendSpreadsheetRow(page *Rows, number int, cells []string, bytes *int) error {
	*bytes += 16
	if *bytes > maxSpreadsheetPageBytes {
		return ErrSpreadsheetLimit
	}
	for _, cell := range cells {
		*bytes += 16 + len(cell)
		if *bytes > maxSpreadsheetPageBytes {
			return ErrSpreadsheetLimit
		}
	}
	page.Rows = append(page.Rows, SpreadsheetRow{Row: number, Cells: cells})
	return nil
}

// ReadSpreadsheetRows reads the same page from a trusted application-supplied stream.
// The caller owns the stream and closes it even when the reader stops early.
func ReadSpreadsheetRows(ctx context.Context, reader io.Reader, mimeType string, input RowsInput) (Rows, error) {
	if input.Count < 0 {
		return Rows{}, errors.New("row count must be nonnegative")
	}
	input.From = max(1, input.From)
	inputReader := cancelRowsReader{context: ctx, source: reader}
	switch mimeType {
	case "text/csv":
		return delimitedRows(inputReader, ',', input)
	case "text/tab-separated-values":
		return delimitedRows(inputReader, '\t', input)
	case spreadsheetXLSX:
		return xlsxRows(ctx, inputReader, input)
	default:
		return Rows{}, ErrSpreadsheetFormat
	}
}

type cancelRowsReader struct {
	context context.Context
	source  io.Reader
}

// Read bounds work after an application or agent cancels the page.
func (reader cancelRowsReader) Read(buffer []byte) (int, error) {
	if err := reader.context.Err(); err != nil {
		return 0, err
	}
	return reader.source.Read(buffer)
}
