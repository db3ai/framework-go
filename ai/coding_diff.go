package ai

import (
	"errors"
	"slices"
	"strings"
	"unicode"
)

type codingDiffLine struct {
	kind byte
	text string
}

// applyCodingDiff reads the Responses contextual diff format and assembles all changes before writing a file.
func applyCodingDiff(original, diff string, create bool) (string, error) {
	lines := strings.Split(strings.TrimSuffix(diff, "\n"), "\n")
	if diff == "" {
		lines = nil
	}
	for index := range lines {
		lines[index] = strings.TrimSuffix(lines[index], "\r")
	}
	if create {
		contents := make([]string, 0, len(lines))
		for _, line := range lines {
			if codingDiffEnd(line) {
				break
			}
			if !strings.HasPrefix(line, "+") {
				return "", errors.New("a new file diff must contain only added lines")
			}
			contents = append(contents, line[1:])
		}
		return strings.Join(contents, "\n"), nil
	}

	source := strings.Split(original, "\n")
	result := make([]string, 0, len(source))
	cursor := 0
	for len(lines) != 0 && !codingDiffEnd(lines[0]) && lines[0] != "*** End of File" {
		start := cursor
		if anchor, ok := strings.CutPrefix(lines[0], "@@ "); ok {
			start = codingDiffAnchor(source, start, anchor)
			lines = lines[1:]
		} else if lines[0] == "@@" {
			lines = lines[1:]
		} else if cursor != 0 {
			return "", errors.New("a new patch section needs a context marker")
		}
		var section []codingDiffLine
		var before []string
		for len(lines) != 0 && !strings.HasPrefix(lines[0], "@@") && !strings.HasPrefix(lines[0], "***") {
			line := lines[0]
			lines = lines[1:]
			if line == "" {
				line = " "
			}
			kind, text := line[0], line[1:]
			if kind != ' ' && kind != '+' && kind != '-' {
				return "", errors.New("invalid line in file diff")
			}
			section = append(section, codingDiffLine{kind, text})
			if kind != '+' {
				before = append(before, text)
			}
		}
		eof := len(lines) != 0 && lines[0] == "*** End of File"
		if eof {
			lines = lines[1:]
		} else if len(section) == 0 {
			return "", errors.New("empty patch section")
		}
		match := -1
		if eof {
			match = codingDiffContext(source, before, max(start, len(source)-len(before)))
		}
		if match < 0 {
			match = codingDiffContext(source, before, start)
		}
		if match < 0 {
			return "", errors.New("the file no longer matches the patch context")
		}
		result = append(result, source[cursor:match]...)
		cursor = match
		for _, change := range section {
			switch change.kind {
			case ' ':
				result = append(result, source[cursor])
				cursor++
			case '-':
				cursor++
			case '+':
				result = append(result, change.text)
			}
		}
	}
	return strings.Join(append(result, source[cursor:]...), "\n"), nil
}

// codingDiffEnd recognizes file-level markers without consuming added or removed text.
func codingDiffEnd(line string) bool {
	return strings.HasPrefix(line, "*** End Patch") || strings.HasPrefix(line, "*** Add File:") ||
		strings.HasPrefix(line, "*** Update File:") || strings.HasPrefix(line, "*** Delete File:")
}

// codingDiffAnchor skips to the first exact or whitespace-equivalent anchor outside processed text.
func codingDiffAnchor(source []string, start int, anchor string) int {
	if strings.TrimSpace(anchor) == "" {
		return start
	}
	if !slices.Contains(source[:start], anchor) {
		if offset := slices.Index(source[start:], anchor); offset >= 0 {
			return start + offset + 1
		}
	}
	match := func(line string) bool { return strings.TrimSpace(line) == strings.TrimSpace(anchor) }
	if !slices.ContainsFunc(source[:start], match) {
		if offset := slices.IndexFunc(source[start:], match); offset >= 0 {
			return start + offset + 1
		}
	}
	return start
}

// codingDiffContext tries exact matches before the two whitespace fallbacks.
func codingDiffContext(source, before []string, start int) int {
	if len(before) == 0 {
		return start
	}
	for _, normalize := range []func(string) string{identityLine, trimLineEnd, strings.TrimSpace} {
		if offset := findCodingLines(source[start:], before, normalize); offset >= 0 {
			return start + offset
		}
	}
	return -1
}

// identityLine preserves the original line during exact context comparison.
func identityLine(line string) string { return line }

// trimLineEnd discards trailing whitespace for a context fallback.
func trimLineEnd(line string) string { return strings.TrimRightFunc(line, unicode.IsSpace) }

// findCodingLines searches contextual lines in linear time, including repeated lines.
func findCodingLines(source, context []string, normalize func(string) string) int {
	if len(context) > len(source) {
		return -1
	}
	pattern := make([]string, len(context))
	for index, line := range context {
		pattern[index] = normalize(line)
	}
	prefix := make([]int, len(pattern))
	matched := 0
	for index := 1; index < len(pattern); index++ {
		for matched > 0 && pattern[index] != pattern[matched] {
			matched = prefix[matched-1]
		}
		if pattern[index] == pattern[matched] {
			matched++
		}
		prefix[index] = matched
	}
	matched = 0
	for index, line := range source {
		line = normalize(line)
		for matched > 0 && line != pattern[matched] {
			matched = prefix[matched-1]
		}
		if line == pattern[matched] {
			matched++
		}
		if matched == len(pattern) {
			return index + 1 - matched
		}
	}
	return -1
}
