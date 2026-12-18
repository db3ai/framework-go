package media

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"unicode/utf8"
)

type spreadsheetDelimitedReader struct {
	input        *bufio.Reader
	delimiter    byte
	skipLineFeed bool
}

// delimitedRows reads only through the requested page and one further row.
func delimitedRows(source io.Reader, delimiter byte, input RowsInput) (Rows, error) {
	reader := spreadsheetDelimitedReader{input: bufio.NewReader(source), delimiter: delimiter}
	if prefix, _ := reader.input.Peek(3); bytes.Equal(prefix, []byte{0xef, 0xbb, 0xbf}) {
		_, _ = reader.input.Discard(3)
	}
	page := Rows{Sheets: []string{}, Rows: []SpreadsheetRow{}}
	size := 0
	for number := 1; ; number++ {
		cells, err := reader.row()
		if errors.Is(err, io.EOF) {
			return page, nil
		}
		if err != nil {
			return Rows{}, err
		}
		if number < input.From {
			continue
		}
		if len(page.Rows) == input.Count {
			page.More = true
			return page, nil
		}
		if err := appendSpreadsheetRow(&page, number, cells, &size); err != nil {
			return Rows{}, err
		}
	}
}

// row preserves blank records, escaped quotes and line breaks inside a quoted cell.
func (reader *spreadsheetDelimitedReader) row() ([]string, error) {
	var cells []string
	var cell []byte
	var quoted, closingQuote, started bool
	var size int
	for {
		next, err := reader.input.ReadByte()
		if err != nil {
			if errors.Is(err, io.EOF) && started {
				return append(cells, cellText(cell)), nil
			}
			return nil, err
		}
		if reader.skipLineFeed {
			reader.skipLineFeed = false
			if next == '\n' {
				continue
			}
		}
		size++
		if size > maxSpreadsheetRowBytes {
			return nil, ErrSpreadsheetLimit
		}
		if quoted {
			switch {
			case closingQuote:
				closingQuote = false
				if next == '"' {
					cell = append(cell, next)
					continue
				}
				quoted = false
			case next == '"':
				closingQuote = true
				continue
			default:
				cell = append(cell, next)
				continue
			}
		}
		switch {
		case next == '\n' || next == '\r':
			reader.skipLineFeed = next == '\r'
			return append(cells, cellText(cell)), nil
		case next == '"' && len(cell) == 0:
			quoted = true
		case next == reader.delimiter:
			if len(cells)+1 >= maxSpreadsheetColumns {
				return nil, ErrSpreadsheetLimit
			}
			cells = append(cells, cellText(cell))
			cell = cell[:0]
		default:
			cell = append(cell, next)
		}
		started = true
	}
}

// cellText returns valid UTF-8 for model and JSON callers, including replacement for invalid input.
func cellText(cell []byte) string {
	if utf8.Valid(cell) {
		return string(cell)
	}
	return string(bytes.Runes(cell))
}
