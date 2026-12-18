// Package agentguide manages the framework's marked instructions in an application.
package agentguide

import (
	_ "embed"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
)

const (
	startMarker = "<!-- @db3.ai/app:start -->"
	endMarker   = "<!-- @db3.ai/app:end -->"
	usage       = "Usage: db3-agents [--target PATH] [--check | --update]\n       db3-agents --instructions"
)

//go:embed AGENTS.template.md
var template string

//go:embed agent-instructions.md
var instructions string

type options struct {
	target string
	check  bool
	update bool
}

// Run adds, checks or updates the installed framework block independently of the application.
func Run(directory string, arguments []string, output io.Writer) error {
	if len(arguments) == 1 {
		switch arguments[0] {
		case "--help", "-h":
			_, err := fmt.Fprintln(output, usage)
			return err
		case "--instructions":
			_, err := io.WriteString(output, instructions)
			return err
		}
	}
	option, err := parse(arguments)
	if err != nil {
		return err
	}
	path := option.target
	if !filepath.IsAbs(path) {
		path = filepath.Join(directory, path)
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return err
	}
	previous, err := readInstructions(path)
	if err != nil {
		return err
	}
	begin, end, err := bounds(previous.content)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if option.check {
		if begin < 0 {
			return fmt.Errorf("%s does not contain the @db3.ai/app instruction scaffold", path)
		}
		_, err := fmt.Fprintf(output, "%s contains the @db3.ai/app instruction scaffold.\n", path)
		return err
	}
	updated, action := describeChange(previous.content, begin, end, option.update)
	if updated != previous.content {
		if err := publishInstructions(path, previous, updated); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(output, "%s the @db3.ai/app instructions in %s.\n", action, path)
	return err
}

// parse validates supported flags before the command reads the application file.
func parse(arguments []string) (options, error) {
	option := options{target: "AGENTS.md"}
	for index := 0; index < len(arguments); index++ {
		switch arguments[index] {
		case "--check":
			option.check = true
		case "--update":
			option.update = true
		case "--target":
			index++
			if index == len(arguments) || arguments[index] == "" || strings.HasPrefix(arguments[index], "--") {
				return options{}, errors.New("--target requires a file path")
			}
			option.target = arguments[index]
		default:
			return options{}, fmt.Errorf("unknown db3-agents option %q", arguments[index])
		}
	}
	if option.check && option.update {
		return options{}, errors.New("--check and --update cannot be used together")
	}
	return option, nil
}

// bounds accepts one ordered pair of framework markers or an entirely unmanaged file.
func bounds(content string) (int, int, error) {
	begin, end := strings.Index(content, startMarker), strings.Index(content, endMarker)
	if begin == -1 && end == -1 {
		return -1, -1, nil
	}
	if begin < 0 || end < begin || strings.Count(content, startMarker) != 1 || strings.Count(content, endMarker) != 1 {
		return 0, 0, errors.New("framework markers must form one complete ordered block")
	}
	return begin, end + len(endMarker), nil
}

// describeChange keeps the project's existing bytes outside the managed block.
func describeChange(content string, begin, end int, update bool) (string, string) {
	if begin >= 0 && !update {
		return content, "Found"
	}
	newline := "\n"
	if strings.Contains(content, "\r\n") {
		newline = "\r\n"
	}
	block := strings.ReplaceAll(template, "\n", newline)
	if begin >= 0 {
		return content[:begin] + strings.TrimSuffix(block, newline) + content[end:], "Updated"
	}
	if content == "" {
		return block, "Added"
	}
	separator := newline + newline
	if strings.HasSuffix(content, separator) {
		separator = ""
	} else if strings.HasSuffix(content, newline) {
		separator = newline
	}
	return content + separator + block, "Added"
}
