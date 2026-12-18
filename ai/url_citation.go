package ai

import (
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
)

// URLCitation preserves a provider URL annotation and its UTF-16 range in the original text.
type URLCitation struct {
	URL        string `json:"url"`
	Title      string `json:"title"`
	StartIndex int    `json:"startIndex"`
	EndIndex   int    `json:"endIndex"`
}

// appendResponseCitations accepts bounded link annotations from one provider text part.
func appendResponseCitations(citations []URLCitation, annotations []json.RawMessage, offset, length int) ([]URLCitation, error) {
	for _, raw := range annotations {
		var item struct {
			Type, URL, Title string
			Start            *int `json:"start_index"`
			End              *int `json:"end_index"`
		}
		if json.Unmarshal(raw, &item) != nil || item.Type != "url_citation" || len(item.URL) > 4096 ||
			item.Start == nil || item.End == nil || *item.Start < 0 || *item.End < *item.Start || *item.End > length {
			continue
		}
		link, err := url.Parse(item.URL)
		if err != nil || link.Hostname() == "" || link.User != nil || (link.Scheme != "https" && link.Scheme != "http") {
			continue
		}
		if len(citations) >= 100 {
			return nil, errors.New("AI provider returned too many URL citations")
		}
		title := item.Title
		if title == "" {
			title = item.URL
		}
		characters := []rune(title)
		citations = append(citations, URLCitation{URL: link.String(), Title: string(characters[:min(800, len(characters))]),
			StartIndex: offset + *item.Start, EndIndex: offset + *item.End})
	}
	return citations, nil
}

// utf16Length counts browser string positions without copying the response text.
func utf16Length(text string) int {
	length := 0
	for _, character := range text {
		length++
		if character > 0xffff {
			length++
		}
	}
	return length
}

// displayCitations projects stable owner-visible annotation IDs for streams and snapshots.
func displayCitations(id string, citations []URLCitation, files []FileCitation) []any {
	result := make([]any, 0, len(citations)+len(files))
	for index, citation := range citations {
		result = append(result, map[string]any{
			"id": id + ":citation:" + strconv.Itoa(index), "type": "url", "url": citation.URL, "title": citation.Title,
			"startIndex": citation.StartIndex, "endIndex": citation.EndIndex,
		})
	}
	for index, file := range files {
		result = append(result, map[string]any{
			"id": id + ":file-citation:" + strconv.Itoa(index), "type": "file", "fileId": file.FileID,
			"title": file.Title, "index": file.Index,
		})
	}
	return result
}
