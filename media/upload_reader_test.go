package media

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// TestCheckUploadRejectsInterruptedPrefix keeps a broken transport distinct from a short, valid file.
func TestCheckUploadRejectsInterruptedPrefix(t *testing.T) {
	input := io.MultiReader(strings.NewReader("hi"), iotest.ErrReader(io.ErrUnexpectedEOF))
	_, err := checkUpload(input, uploadTypes[UploadText], "note.txt", 100)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("interrupted upload returned %v", err)
	}
}

// TestCheckUploadPreservesSplitUTF8AtLimit accepts a valid character split across reads at the byte limit.
func TestCheckUploadPreservesSplitUTF8AtLimit(t *testing.T) {
	const text = "A checked note with a snowman ☃."
	input := iotest.OneByteReader(strings.NewReader(text))
	checked, err := checkUpload(input, uploadTypes[UploadText], "note.txt", int64(len(text)))
	if err != nil {
		t.Fatal(err)
	}
	result, err := io.ReadAll(checked)
	if err != nil || string(result) != text {
		t.Fatalf("checked upload returned %q, %v", result, err)
	}
}
