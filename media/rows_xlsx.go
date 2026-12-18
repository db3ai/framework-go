package media

import (
	"archive/zip"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
)

const maxWorkbookArchive = 64 << 20
const maxWorkbookXML = 64 << 20
const maxWorkbookMetadata = 1 << 20

var errWorkbook = errors.New("The file is not an Excel workbook.")

type workbookReader struct {
	context context.Context
	archive *zip.Reader
}

type workbookSheet struct {
	Name string `xml:"name,attr"`
	ID   string `xml:"id,attr"`
}

type workbookRelationship struct {
	ID         string `xml:"Id,attr"`
	Target     string `xml:"Target,attr"`
	TargetMode string `xml:"TargetMode,attr"`
}

type workbookCell struct {
	value  string
	shared int
}

type workbookRow struct {
	number int
	cells  []workbookCell
}

// xlsxRows spools the zip once and streams only the selected sheet and referenced strings.
func xlsxRows(ctx context.Context, source io.Reader, input RowsInput) (Rows, error) {
	file, err := os.CreateTemp("", "db3-rows-*.xlsx")
	if err != nil {
		return Rows{}, err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	size, err := io.Copy(file, io.LimitReader(source, maxWorkbookArchive+1))
	if err != nil {
		return Rows{}, err
	}
	if size > maxWorkbookArchive {
		return Rows{}, ErrSpreadsheetLimit
	}
	archive, err := zip.NewReader(file, size)
	if err != nil {
		return Rows{}, errWorkbook
	}
	workbook := workbookReader{context: ctx, archive: archive}
	sheets, selected, part, err := workbook.selectSheet(input.Sheet)
	if err != nil {
		return Rows{}, err
	}
	rows, more, err := workbook.sheetRows(part, input)
	if err != nil {
		return Rows{}, err
	}
	shared, err := workbook.sharedStrings(rows)
	if err != nil {
		return Rows{}, err
	}
	page := Rows{Sheets: sheets, Sheet: &selected, Rows: []SpreadsheetRow{}, More: more}
	bytes := 0
	for _, row := range rows {
		cells := make([]string, len(row.cells))
		for index, cell := range row.cells {
			cells[index] = cell.value
			if cell.shared > 0 {
				cells[index] = shared[cell.shared-1]
			}
		}
		if err := appendSpreadsheetRow(&page, row.number, cells, &bytes); err != nil {
			return Rows{}, err
		}
	}
	return page, nil
}

// openPart opens XML inside the archive without extracting paths or following external relationships.
func (workbook workbookReader) openPart(name string, limit int64) (*workbookXML, io.Closer, error) {
	source, err := workbook.archive.Open(name)
	if err != nil {
		return nil, nil, errWorkbook
	}
	capped := &workbookXMLLimit{
		source: cancelRowsReader{context: workbook.context, source: source}, remaining: limit, window: maxSpreadsheetRowBytes,
	}
	return &workbookXML{Decoder: xml.NewDecoder(capped), input: capped}, source, nil
}

type workbookXML struct {
	*xml.Decoder
	input *workbookXMLLimit
}

// Token gives each XML token a fresh bounded parsing window.
func (decoder *workbookXML) Token() (xml.Token, error) {
	decoder.input.window = maxSpreadsheetRowBytes
	return decoder.Decoder.Token()
}

// Skip advances across a single unused row or string without accumulating its contents.
func (decoder *workbookXML) Skip() error {
	decoder.input.window = maxSpreadsheetRowBytes
	return decoder.Decoder.Skip()
}

// DecodeElement bounds the complete cell or selected string being materialized.
func (decoder *workbookXML) DecodeElement(output any, start *xml.StartElement) error {
	decoder.input.window = maxSpreadsheetRowBytes
	return decoder.Decoder.DecodeElement(output, start)
}

type workbookXMLLimit struct {
	source    io.Reader
	remaining int64
	window    int64
}

// Read enforces both the inflated part budget and the current decoding window.
func (reader *workbookXMLLimit) Read(data []byte) (int, error) {
	if reader.remaining <= 0 || reader.window <= 0 {
		return 0, ErrSpreadsheetLimit
	}
	count, err := reader.source.Read(data[:min(int64(len(data)), reader.remaining, reader.window)])
	reader.remaining -= int64(count)
	reader.window -= int64(count)
	return count, err
}

// metadata loads the small package maps required to find a worksheet.
func (workbook workbookReader) metadata(name string, result any) error {
	decoder, source, err := workbook.openPart(name, maxWorkbookMetadata)
	if err != nil {
		return err
	}
	defer source.Close()
	return decoder.Decode(result)
}

// selectSheet resolves the first or named sheet through the workbook relationship table.
func (workbook workbookReader) selectSheet(name *string) ([]string, string, string, error) {
	var document struct {
		Sheets []workbookSheet `xml:"sheets>sheet"`
	}
	if err := workbook.metadata("xl/workbook.xml", &document); err != nil {
		return nil, "", "", err
	}
	if len(document.Sheets) == 0 {
		return nil, "", "", errors.New("The workbook has no sheets.")
	}
	selected := document.Sheets[0].Name
	if name != nil {
		selected = *name
	}
	sheets := make([]string, 0, len(document.Sheets))
	var id string
	for _, sheet := range document.Sheets {
		sheets = append(sheets, sheet.Name)
		if sheet.Name == selected && id == "" {
			id = sheet.ID
		}
	}
	if id == "" {
		return nil, "", "", &UnknownSheetError{Name: selected, Sheets: sheets}
	}
	var links struct {
		Relationships []workbookRelationship `xml:"Relationship"`
	}
	if err := workbook.metadata("xl/_rels/workbook.xml.rels", &links); err != nil {
		return nil, "", "", err
	}
	for _, link := range links.Relationships {
		if link.ID == id && link.TargetMode != "External" && link.Target != "" {
			part := path.Join("xl", link.Target)
			if strings.HasPrefix(link.Target, "/") {
				part = path.Clean(strings.TrimPrefix(link.Target, "/"))
			}
			if fs.ValidPath(part) && part != "." {
				return sheets, selected, part, nil
			}
		}
	}
	return nil, "", "", errWorkbook
}

// sheetRows advances past earlier rows and retains the requested window with its original indices.
func (workbook workbookReader) sheetRows(part string, input RowsInput) ([]workbookRow, bool, error) {
	decoder, source, err := workbook.openPart(part, maxWorkbookXML)
	if err != nil {
		return nil, false, err
	}
	defer source.Close()
	rows := []workbookRow{}
	next, bytes := 1, 0
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			return rows, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		start, ok := token.(xml.StartElement)
		if !ok || start.Name.Local != "row" {
			continue
		}
		number := next
		for _, attribute := range start.Attr {
			if attribute.Name.Local == "r" {
				if n, err := strconv.Atoi(attribute.Value); err == nil && n > 0 && n <= 1_048_576 {
					number = n
				}
			}
		}
		next = number + 1
		if number < input.From {
			if err := decoder.Skip(); err != nil {
				return nil, false, err
			}
			continue
		}
		if len(rows) == input.Count {
			return rows, true, nil
		}
		bytes += 16
		if bytes > maxSpreadsheetPageBytes {
			return nil, false, ErrSpreadsheetLimit
		}
		cells, err := readWorkbookRow(decoder, start, &bytes)
		if err != nil {
			return nil, false, err
		}
		rows = append(rows, workbookRow{number: number, cells: cells})
	}
}

// sharedStrings resolves only the string indices referenced by the retained page.
func (workbook workbookReader) sharedStrings(rows []workbookRow) (map[int]string, error) {
	wanted := map[int]bool{}
	for _, row := range rows {
		for _, cell := range row.cells {
			if cell.shared > 0 {
				wanted[cell.shared-1] = true
			}
		}
	}
	values := map[int]string{}
	if len(wanted) == 0 {
		return values, nil
	}
	decoder, source, err := workbook.openPart("xl/sharedStrings.xml", maxWorkbookXML)
	if err != nil {
		return nil, err
	}
	defer source.Close()
	index, size := 0, 0
	for len(values) < len(wanted) {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if start, ok := token.(xml.StartElement); ok && start.Name.Local == "si" {
			if wanted[index] {
				var text workbookText
				if err := decoder.DecodeElement(&text, &start); err != nil {
					return nil, err
				}
				size += len(text)
				if size > maxSpreadsheetPageBytes {
					return nil, ErrSpreadsheetLimit
				}
				values[index] = string(text)
			} else if err := decoder.Skip(); err != nil {
				return nil, err
			}
			index++
		}
	}
	return values, nil
}
