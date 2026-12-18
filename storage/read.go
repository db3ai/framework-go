package storage

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"math"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// ErrReadLimit reports a stored file that exceeded the buffered byte budget.
var ErrReadLimit = errors.New("storage byte limit exceeded")

// ReadBytes buffers a file up to maxBytes and closes the stream on every outcome.
// A zero limit accepts an empty file. Provider metadata does not determine the limit.
func ReadBytes(ctx context.Context, disk Disk, name string, maxBytes int64) ([]byte, error) {
	if maxBytes < 0 {
		return nil, fs.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stream, err := disk.Read(ctx, name)
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	readLimit := maxBytes
	if readLimit < math.MaxInt64 {
		readLimit++
	}
	data, err := io.ReadAll(io.LimitReader(contextReader{ctx, stream}, readLimit))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, ErrReadLimit
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

// ReadString decodes bounded UTF-8 text, replacing malformed sequences and consuming one leading BOM.
func ReadString(ctx context.Context, disk Disk, name string, maxBytes int64) (string, error) {
	data, err := ReadBytes(ctx, disk, name, maxBytes)
	if err != nil {
		return "", err
	}
	return decodeUTF8(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf"))), nil
}

// ReadText reads bounded bytes with a named encoding. UTF-8 preserves a leading BOM.
func ReadText(ctx context.Context, disk Disk, name string, maxBytes int64, encoding string) (string, error) {
	data, err := ReadBytes(ctx, disk, name, maxBytes)
	if err != nil || len(data) == 0 {
		return "", err
	}
	label := strings.Map(func(value rune) rune {
		if value >= 'A' && value <= 'Z' {
			return value + ('a' - 'A')
		}
		return value
	}, encoding)
	switch label {
	case "utf8", "utf-8":
		return decodeUTF8(data), nil
	case "ucs2", "ucs-2", "utf16le", "utf-16le":
		units := make([]uint16, len(data)/2)
		for index := range units {
			units[index] = binary.LittleEndian.Uint16(data[index*2:])
		}
		return string(utf16.Decode(units)), nil
	case "latin1", "binary":
		var decoded strings.Builder
		decoded.Grow(len(data))
		for _, value := range data {
			decoded.WriteRune(rune(value))
		}
		return decoded.String(), nil
	case "ascii":
		for index := range data {
			data[index] &= 0x7f
		}
		return string(data), nil
	case "hex":
		return hex.EncodeToString(data), nil
	case "base64":
		return base64.StdEncoding.EncodeToString(data), nil
	case "base64url":
		return base64.RawURLEncoding.EncodeToString(data), nil
	default:
		return "", fs.ErrInvalid
	}
}

// decodeUTF8 replaces each malformed subsequence using the same rule as the text decoder.
func decodeUTF8(data []byte) string {
	if utf8.Valid(data) {
		return string(data)
	}
	var decoded strings.Builder
	decoded.Grow(len(data))
	for len(data) > 0 {
		value, size := utf8.DecodeRune(data)
		if value == utf8.RuneError && size == 1 {
			// Consume the valid prefix of an incomplete sequence as one replacement.
			for size < len(data) && !utf8.FullRune(data[:size+1]) {
				size++
			}
		}
		decoded.WriteRune(value)
		data = data[size:]
	}
	return decoded.String()
}
