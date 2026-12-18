package media

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

const uploadSignatureBytes = 12

// checkUpload verifies a small prefix and restores it to the stream for bounded incremental validation.
func checkUpload(input io.Reader, kind uploadType, name string, maximum int64) (io.Reader, error) {
	buffer := bufio.NewReaderSize(input, uploadSignatureBytes)
	header, err := buffer.Peek(uploadSignatureBytes)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if len(header) == 0 {
		return nil, &UploadRefusal{Message: name + " is empty."}
	}
	if !kind.matches(header) {
		return nil, &UploadRefusal{Message: fmt.Sprintf("%s is not a %s file.", name, kind.label)}
	}
	return &uploadReader{
		input: buffer,
		name:  name, kind: kind, maximum: maximum, remaining: maximum,
	}, nil
}

type uploadReader struct {
	input     io.Reader
	name      string
	kind      uploadType
	maximum   int64
	remaining int64
	partial   []byte
}

// Read verifies each chunk before storage can commit it and reads at most one byte beyond the limit.
func (reader *uploadReader) Read(output []byte) (int, error) {
	if reader.remaining < int64(len(output)) {
		output = output[:int(reader.remaining)+1]
	}
	count, err := reader.input.Read(output)
	reader.remaining -= int64(count)
	if reader.remaining < 0 {
		return 0, uploadTooLarge(reader.name, reader.maximum)
	}
	if reader.kind.text {
		if err := reader.checkText(output[:count], errors.Is(err, io.EOF)); err != nil {
			return 0, err
		}
	}
	return count, err
}

// checkText allows a UTF-8 rune to cross chunks and rejects invalid or truncated text.
func (reader *uploadReader) checkText(chunk []byte, end bool) error {
	if bytes.IndexByte(chunk, 0) >= 0 {
		return &UploadRefusal{Message: fmt.Sprintf("%s is not a %s file.", reader.name, reader.kind.label)}
	}
	if len(reader.partial) != 0 {
		chunk = append(reader.partial, chunk...)
		reader.partial = nil
	}
	if utf8.Valid(chunk) {
		return nil
	}
	for len(chunk) != 0 {
		if !end && !utf8.FullRune(chunk) {
			reader.partial = append(reader.partial, chunk...)
			return nil
		}
		character, width := utf8.DecodeRune(chunk)
		if character == utf8.RuneError && width == 1 {
			return &UploadRefusal{Message: reader.name + " is not UTF-8 text."}
		}
		chunk = chunk[width:]
	}
	return nil
}
