package migrations

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

var numericLiteral = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?$`)

// normalizeDefault checks static values against the storage family and produces canonical JSON.
func normalizeDefault(column SchemaColumn) (json.RawMessage, error) {
	if !json.Valid(column.Default) {
		return nil, errors.New("invalid literal default")
	}
	decoder := json.NewDecoder(bytes.NewReader(column.Default))
	decoder.UseNumber()
	var literal any
	if err := decoder.Decode(&literal); err != nil {
		return nil, err
	}
	if literal == nil {
		if !column.Nullable {
			return nil, errors.New("a required column cannot default to null")
		}
		return nil, nil
	}
	if numberType.MatchString(column.SQLType) || decimalType.MatchString(column.SQLType) {
		number, err := numericDefault(column.SQLType, literal)
		return json.RawMessage(number), err
	}
	text, ok := literal.(string)
	if !ok {
		return nil, errors.New("the column needs a text literal default")
	}
	if column.Charset == "ascii" && utf8.RuneCountInString(text) != len(text) {
		return nil, errors.New("an ASCII column requires an ASCII default")
	}
	if parts := boundedType.FindStringSubmatch(column.SQLType); parts != nil {
		limit, _ := strconv.Atoi(parts[2])
		size := len(text)
		if isText(column.SQLType) {
			size = utf8.RuneCountInString(text)
		}
		if size > limit {
			return nil, errors.New("literal default exceeds column length")
		}
	}
	if column.SQLType == "json" && !json.Valid([]byte(text)) {
		return nil, errors.New("the JSON default must contain valid JSON")
	}
	encoded, err := json.Marshal(text)
	return json.RawMessage(encoded), err
}

// numericDefault validates exact integer/decimal ranges without rounding through float64.
func numericDefault(kind string, literal any) (string, error) {
	number, ok := literal.(json.Number)
	if !ok || !numericLiteral.MatchString(string(number)) {
		if kind == "tinyint" {
			if flag, ok := literal.(bool); ok {
				if flag {
					return "1", nil
				}
				return "0", nil
			}
		}
		return "", errors.New("the column needs a plain numeric default")
	}
	raw := string(number)
	unsigned := strings.HasSuffix(kind, " unsigned")
	if unsigned && strings.HasPrefix(raw, "-") {
		return "", errors.New("negative default on unsigned column")
	}
	family := strings.TrimSuffix(kind, " unsigned")
	if parts := decimalType.FindStringSubmatch(kind); parts != nil {
		precision, _ := strconv.Atoi(parts[1])
		scale, _ := strconv.Atoi(parts[2])
		whole, fraction, _ := strings.Cut(strings.TrimPrefix(raw, "-"), ".")
		if len(strings.TrimLeft(whole, "0")) > precision-scale || len(fraction) > scale {
			return "", errors.New("decimal default is outside the declared precision")
		}
		if strings.Contains(raw, ".") {
			raw = strings.TrimRight(strings.TrimRight(raw, "0"), ".")
		}
		if raw == "-0" {
			raw = "0"
		}
		return raw, nil
	}
	bits := map[string]int{"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "bigint": 64}[family]
	if unsigned {
		value, err := strconv.ParseUint(raw, 10, bits)
		return strconv.FormatUint(value, 10), err
	}
	value, err := strconv.ParseInt(raw, 10, bits)
	return strconv.FormatInt(value, 10), err
}

// columnSQL renders a validated name, storage type, nullability, and static default.
func columnSQL(column SchemaColumn) string {
	value := quote(column.Name) + " " + column.SQLType
	if column.Charset != "" {
		value += " CHARACTER SET " + quote(column.Charset)
	}
	if column.Collation != "" {
		value += " COLLATE " + quote(column.Collation)
	}
	if !column.Nullable {
		value += " NOT NULL"
	} else {
		value += " NULL"
	}
	if column.AutoIncrement {
		value += " AUTO_INCREMENT"
	}
	if column.Default != nil {
		value += " DEFAULT " + defaultSQL(column.Default)
	}
	if column.Comment != "" {
		value += " COMMENT " + schemaCommentSQL(column.Comment)
	}
	return value
}

// validSchemaComment limits the portable quoting grammar independently of the server's SQL mode.
func validSchemaComment(comment string) bool {
	return utf8.ValidString(comment) && utf8.RuneCountInString(comment) <= 1024 && !strings.ContainsAny(comment, "\\\x00")
}

// schemaCommentSQL quotes a validated comment by doubling its single quotes.
func schemaCommentSQL(comment string) string {
	return "'" + strings.ReplaceAll(comment, "'", "''") + "'"
}

// defaultSQL renders validated numbers directly and text through a SQL-mode-independent literal.
func defaultSQL(value json.RawMessage) string {
	if value[0] != '"' {
		return string(value)
	}
	var text string
	_ = json.Unmarshal(value, &text)
	if text == "" {
		return "''"
	}
	return "0x" + hex.EncodeToString([]byte(text))
}

// columnList quotes an ordered collection of known identifiers.
func columnList(names []string) string {
	parts := make([]string, len(names))
	for index, name := range names {
		parts[index] = quote(name)
	}
	return strings.Join(parts, ",")
}

// createTableSQL builds the table and local indexes before any cross-table foreign keys.
func createTableSQL(table SchemaTable) string {
	columns := make([]string, 0, len(table.Columns)+len(table.Indexes)+1)
	for _, column := range table.Columns {
		columns = append(columns, columnSQL(column))
	}
	if len(table.PrimaryKey) > 0 {
		columns = append(columns, "PRIMARY KEY ("+columnList(table.PrimaryKey)+")")
	}
	for _, index := range table.Indexes {
		columns = append(columns, indexSQL(index))
	}
	statement := "CREATE TABLE " + quote(table.Name) + " (" + strings.Join(columns, ", ") + ") ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4"
	if table.Comment != "" {
		statement += " COMMENT=" + schemaCommentSQL(table.Comment)
	}
	return statement
}

// indexSQL preserves column order and emits native cosine indexes for vectors.
func indexSQL(index SchemaIndex) string {
	if index.Vector {
		return "VECTOR INDEX " + quote(index.Name) + " (" + columnList(index.Columns) + ") DISTANCE=cosine"
	}
	prefix := "INDEX "
	if index.Unique {
		prefix = "UNIQUE INDEX "
	}
	return prefix + quote(index.Name) + " (" + columnList(index.Columns) + ")"
}

// foreignSQL renders a local constraint with explicit update and deletion actions.
func foreignSQL(link ForeignKey) string {
	return fmt.Sprintf("CONSTRAINT %s FOREIGN KEY (%s) REFERENCES %s (%s) ON DELETE %s ON UPDATE %s",
		quote(link.Name), quote(link.Column), quote(link.TargetTable), quote(link.TargetColumn), link.OnDelete, link.OnUpdate)
}
