package ecmascript

import "strconv"

// JSONPropertyOrder ranks array-index names before ordinary JSON properties.
// Use a stable sort so ordinary names retain their original order.
func JSONPropertyOrder(name string) uint64 {
	const ordinary = 1<<32 - 1
	if len(name) == 0 || len(name) > 10 || name[0] < '0' || name[0] > '9' || len(name) > 1 && name[0] == '0' {
		return ordinary
	}
	index, err := strconv.ParseUint(name, 10, 32)
	if err != nil {
		return ordinary
	}
	return index
}

// AppendJSONString encodes a UTF-8 string with the escaping used by JSON.stringify.
func AppendJSONString(document []byte, value string) []byte {
	const hex = "0123456789abcdef"
	document = append(document, '"')
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch c {
		case '"', '\\':
			document = append(document, '\\', c)
		case '\b':
			document = append(document, "\\b"...)
		case '\f':
			document = append(document, "\\f"...)
		case '\n':
			document = append(document, "\\n"...)
		case '\r':
			document = append(document, "\\r"...)
		case '\t':
			document = append(document, "\\t"...)
		default:
			if c < ' ' {
				document = append(document, '\\', 'u', '0', '0', hex[c>>4], hex[c&15])
			} else {
				document = append(document, c)
			}
		}
	}
	return append(document, '"')
}
