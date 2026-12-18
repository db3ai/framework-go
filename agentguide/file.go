package agentguide

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"unicode/utf8"

	"github.com/db3ai/framework-go/internal/ulid"
)

type instructionFile struct {
	content string
	mode    os.FileMode
	exists  bool
}

// readInstructions loads a regular UTF-8 file and treats an absent path as unmanaged.
func readInstructions(path string) (instructionFile, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return instructionFile{}, nil
	}
	if err != nil {
		return instructionFile{}, err
	}
	if !info.Mode().IsRegular() {
		return instructionFile{}, fmt.Errorf("%s must be a regular instruction file", path)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		return instructionFile{}, err
	}
	if !utf8.Valid(content) {
		return instructionFile{}, fmt.Errorf("%s must contain UTF-8 instructions", path)
	}
	return instructionFile{content: string(content), mode: info.Mode().Perm(), exists: true}, nil
}

// publishInstructions stages a complete file, then checks the original before publishing.
func publishInstructions(path string, previous instructionFile, content string) error {
	id, err := ulid.New()
	if err != nil {
		return err
	}
	temporary := filepath.Join(filepath.Dir(path), ".db3-agents-"+id)
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0666)
	if err != nil {
		return err
	}
	defer os.Remove(temporary)
	_, writeErr := io.WriteString(file, content)
	if previous.exists {
		writeErr = errors.Join(writeErr, file.Chmod(previous.mode))
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	current, err := readInstructions(path)
	if err != nil {
		return err
	}
	if current != previous {
		return fmt.Errorf("%s changed while preparing the instruction update", path)
	}
	if previous.exists {
		return os.Rename(temporary, path)
	}
	return os.Link(temporary, path)
}
