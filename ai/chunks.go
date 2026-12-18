package ai

import (
	"errors"
	"regexp"
	"sort"
	"strings"
	"unicode/utf16"

	"github.com/db3ai/framework-go/ai/internal/cl100k"
)

// EmbeddingTextChunk carries an exact source slice and its complete, bounded provider input.
// Start and End are UTF-16 source offsets, with End exclusive.
type EmbeddingTextChunk struct {
	Index   int     `json:"index"`
	Text    string  `json:"text"`
	Heading *string `json:"heading"`
	Input   string  `json:"input"`
	Start   int     `json:"start"`
	End     int     `json:"end"`
	Tokens  int     `json:"tokens"`
}

// EmbeddingTextChunkOptions holds the shared source prefix and optional token budgets.
// Nil budgets use the framework defaults. An explicit zero overlap disables overlap.
type EmbeddingTextChunkOptions struct {
	Context       string
	MaxTokens     *int
	OverlapTokens *int
}

type passageHeading struct {
	start int
	title string
}

var chunkBoundaries = [...]*regexp.Regexp{
	regexp.MustCompile(`\n[` + cl100k.SpaceClass + `]*\n`),
	regexp.MustCompile(`[.!?。！？][` + cl100k.SpaceClass + `]+`),
	regexp.MustCompile(`[` + cl100k.SpaceClass + `]+`),
}

var headingLine = regexp.MustCompile(`^(#{1,6})[` + cl100k.SpaceClass + `]+(.+?)(?:[` + cl100k.SpaceClass + `]+#+)?[` + cl100k.SpaceClass + `]*$`)

// ChunkEmbeddingText keeps fitting documents whole and prepares ordered source-backed passages from larger documents.
// The exact cl100k_base budget includes the context, heading and overlap. No provider is contacted.
func ChunkEmbeddingText(text string, options EmbeddingTextChunkOptions) ([]EmbeddingTextChunk, error) {
	maximum := 8000
	if options.MaxTokens != nil {
		maximum = *options.MaxTokens
	}
	if maximum < 64 || maximum > 8191 {
		return nil, errors.New("Embedding chunks require maxTokens between 64 and 8191.")
	}
	overlap := min(128, maximum/8)
	if options.OverlapTokens != nil {
		overlap = *options.OverlapTokens
	}
	if overlap < 0 || overlap > (maximum-1)/2 {
		return nil, errors.New("Embedding overlap must be non-negative and smaller than half the input budget.")
	}
	chunks := []EmbeddingTextChunk{}
	if strings.TrimFunc(text, cl100k.IsSpace) == "" {
		return chunks, nil
	}
	source := utf16.Encode([]rune(text))
	contextBudget := min(512, maximum/8)
	context := boundedChunkPrefix(strings.TrimFunc(options.Context, cl100k.IsSpace), contextBudget)
	if len(source)+utf16Units(embeddingInput(context, nil, "")) <= maximum*8 {
		exact := fromUTF16(source)
		input := embeddingInput(context, nil, exact)
		if count := cl100k.Count(input); count <= maximum {
			return append(chunks, EmbeddingTextChunk{Text: exact, Input: input, End: len(source), Tokens: count}), nil
		}
	}
	headings := markdownPassageHeadings(source)
	start, contentStart := 0, 0
	for start < len(source) {
		var heading *string
		active := sort.Search(len(headings), func(index int) bool { return headings[index].start > contentStart })
		if active > 0 && headings[active-1].title != "" {
			title := boundedChunkPrefix(headings[active-1].title, contextBudget)
			heading = &title
		}
		available := maximum - cl100k.Count(embeddingInput(context, heading, "")) - 8
		end := start + fittingChunkPrefix(characterWindow(source[start:], maximum*8), available)
		if end < len(source) {
			end = naturalChunkBoundary(source, start, end, headings)
		}
		passage := fromUTF16(source[start:end])
		input := embeddingInput(context, heading, passage)
		count := cl100k.Count(input)
		for count > maximum && end > start {
			end--
			if isLowSurrogate(source[end]) && end > 0 {
				end--
			}
			passage = fromUTF16(source[start:end])
			input = embeddingInput(context, heading, passage)
			count = cl100k.Count(input)
		}
		if end <= start {
			return nil, errors.New("Embedding context leaves no room for source text.")
		}
		chunks = append(chunks, EmbeddingTextChunk{
			Index: len(chunks), Text: passage, Heading: heading, Input: input, Start: start, End: end, Tokens: count,
		})
		if end == len(source) {
			break
		}
		contentStart = end
		start = nextChunkStart(source, start, end, overlap)
	}
	return chunks, nil
}

// embeddingInput formats bounded context and heading metadata without rewriting the source slice.
func embeddingInput(context string, heading *string, passage string) string {
	var prefix strings.Builder
	if context != "" {
		prefix.WriteString(context)
		prefix.WriteByte('\n')
	}
	if heading != nil && *heading != "" {
		prefix.WriteString("section: ")
		prefix.WriteString(*heading)
		prefix.WriteByte('\n')
	}
	prefix.WriteString("content:\n")
	prefix.WriteString(passage)
	return prefix.String()
}

// fromUTF16 decodes probes with the same replacement behavior as TextEncoder for a half surrogate.
func fromUTF16(units []uint16) string { return string(utf16.Decode(units)) }

// utf16Units counts browser-compatible offsets from valid UTF-8 text.
func utf16Units(text string) int {
	count := 0
	for _, character := range text {
		count += utf16.RuneLen(character)
	}
	return count
}

// isHighSurrogate reports the leading half of a supplementary Unicode character.
func isHighSurrogate(unit uint16) bool { return unit >= 0xd800 && unit <= 0xdbff }

// isLowSurrogate reports the final half of a supplementary Unicode character.
func isLowSurrogate(unit uint16) bool { return unit >= 0xdc00 && unit <= 0xdfff }

// characterWindow caps raw source before BPE without ending inside a Unicode scalar.
func characterWindow(text []uint16, limit int) []uint16 {
	end := min(len(text), limit)
	if end > 0 && end < len(text) && isHighSurrogate(text[end-1]) && isLowSurrogate(text[end]) {
		end--
	}
	return text[:end]
}

// fittingChunkPrefix probes the original UTF-16 positions before choosing a complete Unicode boundary.
func fittingChunkPrefix(text []uint16, maximum int) int {
	if cl100k.Count(fromUTF16(text)) <= maximum {
		return len(text)
	}
	low, high := 0, len(text)
	for low < high {
		middle := (low + high + 1) / 2
		if cl100k.Count(fromUTF16(text[:middle])) <= maximum {
			low = middle
		} else {
			high = middle - 1
		}
	}
	if low > 0 && isHighSurrogate(text[low-1]) {
		low--
	}
	return low
}

// boundedChunkPrefix caps raw repeated metadata and keeps only a fitting context prefix.
func boundedChunkPrefix(text string, maximum int) string {
	limit := maximum * 8
	candidate := make([]uint16, 0, min(len(text), limit))
	for _, character := range text {
		if len(candidate)+utf16.RuneLen(character) > limit {
			break
		}
		candidate = utf16.AppendRune(candidate, character)
	}
	return strings.TrimFunc(fromUTF16(candidate[:fittingChunkPrefix(candidate, maximum)]), cl100k.IsSpace)
}

// naturalChunkBoundary chooses the last heading, paragraph, sentence, or whitespace break in preference order.
func naturalChunkBoundary(text []uint16, start, end int, headings []passageHeading) int {
	minimum := start + (end-start)/2
	index := sort.Search(len(headings), func(index int) bool { return headings[index].start > end })
	if index > 0 && headings[index-1].start >= minimum {
		return headings[index-1].start
	}
	candidate := fromUTF16(text[minimum:end])
	for _, pattern := range chunkBoundaries {
		matches := pattern.FindAllStringIndex(candidate, -1)
		if len(matches) > 0 {
			return minimum + utf16Units(candidate[:matches[len(matches)-1][1]])
		}
	}
	return end
}

// nextChunkStart retains a fitting suffix and prefers a complete last paragraph when possible.
func nextChunkStart(text []uint16, start, end, overlap int) int {
	if overlap == 0 {
		return end
	}
	low, high := start, end
	for low < high {
		middle := (low + high) / 2
		if cl100k.Count(fromUTF16(text[middle:end])) <= overlap {
			high = middle
		} else {
			low = middle + 1
		}
	}
	if low < len(text) && isLowSurrogate(text[low]) {
		low++
	}
	for index := min(max(0, end-3), len(text)-2); index >= max(0, low-2, start-1); index-- {
		if text[index] == '\n' && text[index+1] == '\n' && index+2 < end {
			return index + 2
		}
	}
	if low > start {
		return low
	}
	return end
}

// markdownPassageHeadings follows heading ancestry outside Markdown fences and tracks UTF-16 starts.
func markdownPassageHeadings(text []uint16) []passageHeading {
	var headings []passageHeading
	var hierarchy [6]string
	var fence byte
	for start := 0; start < len(text); {
		end := start
		for end < len(text) && text[end] != '\r' && text[end] != '\n' && text[end] != '\u2028' && text[end] != '\u2029' {
			end++
		}
		lineEnd := end
		if end < len(text) {
			if text[end] == '\n' {
				lineEnd++
			}
			end++
		}
		line := fromUTF16(text[start:lineEnd])
		trimmed := strings.TrimLeftFunc(line, cl100k.IsSpace)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			if fence == 0 {
				fence = trimmed[0]
			} else if fence == trimmed[0] {
				fence = 0
			}
		} else if fence == 0 && strings.HasPrefix(line, "#") {
			if match := headingLine.FindStringSubmatch(line); match != nil {
				level := len(match[1])
				hierarchy[level-1] = match[2]
				clear(hierarchy[level:])
				var titles []string
				for _, title := range hierarchy[:level] {
					if title != "" {
						titles = append(titles, title)
					}
				}
				headings = append(headings, passageHeading{start: start, title: strings.Join(titles, " > ")})
			}
		}
		start = end
	}
	return headings
}
