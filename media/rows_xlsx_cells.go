package media

import (
	"encoding/xml"
	"strconv"
	"strings"
)

type workbookText string

// UnmarshalXML joins inline or shared text runs in XML order, ignoring phonetic annotations.
func (text *workbookText) UnmarshalXML(decoder *xml.Decoder, start xml.StartElement) error {
	var result strings.Builder
	for {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		switch token := token.(type) {
		case xml.StartElement:
			switch token.Name.Local {
			case "rPh":
				if err := decoder.Skip(); err != nil {
					return err
				}
			case "t":
				var value string
				if err := decoder.DecodeElement(&value, &token); err != nil {
					return err
				}
				if result.Len()+len(value) > maxSpreadsheetRowBytes {
					return ErrSpreadsheetLimit
				}
				result.WriteString(value)
			}
		case xml.EndElement:
			if token.Name == start.Name {
				*text = workbookText(result.String())
				return nil
			}
		}
	}
}

// readWorkbookRow retains sparse positions and cached values within the row and page budgets.
func readWorkbookRow(decoder *workbookXML, start xml.StartElement, pageBytes *int) ([]workbookCell, error) {
	cells := []workbookCell{}
	offset := decoder.InputOffset()
	for {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		if decoder.InputOffset()-offset > maxSpreadsheetRowBytes {
			return nil, ErrSpreadsheetLimit
		}
		switch token := token.(type) {
		case xml.StartElement:
			if token.Name.Local != "c" {
				continue
			}
			column, cell, err := decodeWorkbookCell(decoder, token, len(cells))
			if err != nil {
				return nil, err
			}
			previous := len(cells)
			cells = append(cells, make([]workbookCell, max(0, column+1-previous))...)
			cells[column] = cell
			*pageBytes += len(cell.value) + 32*max(1, len(cells)-previous)
			if *pageBytes > maxSpreadsheetPageBytes {
				return nil, ErrSpreadsheetLimit
			}
		case xml.EndElement:
			if token.Name == start.Name {
				return cells, nil
			}
		}
	}
}

// decodeWorkbookCell reads the stored value, with spreadsheet boolean and shared-string semantics.
func decodeWorkbookCell(decoder *workbookXML, start xml.StartElement, fallbackColumn int) (int, workbookCell, error) {
	var cell struct {
		Reference string       `xml:"r,attr"`
		Type      string       `xml:"t,attr"`
		Value     string       `xml:"v"`
		Inline    workbookText `xml:"is"`
	}
	if err := decoder.DecodeElement(&cell, &start); err != nil {
		return 0, workbookCell{}, err
	}
	column, err := workbookColumn(cell.Reference, fallbackColumn)
	if err != nil {
		return 0, workbookCell{}, err
	}
	result := workbookCell{value: cell.Value}
	switch cell.Type {
	case "s":
		result.value = ""
		if index, err := strconv.Atoi(strings.TrimSpace(cell.Value)); err == nil && index >= 0 && index < 1<<30 {
			result.shared = index + 1
		}
	case "inlineStr":
		result.value = string(cell.Inline)
	case "b":
		result.value = "FALSE"
		if cell.Value == "1" {
			result.value = "TRUE"
		}
	}
	return column, result, nil
}

// workbookColumn converts an Excel column prefix into its zero-based position.
func workbookColumn(reference string, fallback int) (int, error) {
	column := 0
	for _, letter := range reference {
		if letter < 'A' || letter > 'Z' {
			break
		}
		column = column*26 + int(letter-'A') + 1
		if column > maxSpreadsheetColumns {
			return 0, ErrSpreadsheetLimit
		}
	}
	if column == 0 {
		if fallback >= maxSpreadsheetColumns {
			return 0, ErrSpreadsheetLimit
		}
		return fallback, nil
	}
	return column - 1, nil
}
