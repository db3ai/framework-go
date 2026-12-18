package ai

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
)

const fileSearchName = "file_search_call"

// HostedFileSearch configures provider-run retrieval against application-authorized vector stores.
// Filters and RankingOptions are optional Responses API objects.
type HostedFileSearch struct {
	VectorStoreIDs       []string
	MaxResults           uint8
	MaxCalls             uint8
	IncludeSearchResults bool
	Filters              json.RawMessage
	RankingOptions       json.RawMessage
}

// Validate checks file-search options before a provider account sees any store identifiers.
func (search HostedFileSearch) Validate() error {
	if search.MaxCalls < 1 || search.MaxCalls > 8 || search.MaxResults > 50 || len(search.VectorStoreIDs) == 0 {
		return errors.New("AI file search requires vector stores, one to eight calls and at most fifty results")
	}
	var total int
	for _, id := range search.VectorStoreIDs {
		total += len(id)
		if !validVectorStoreID(id) || total > 8<<10 {
			return errors.New("AI file search vector store IDs are invalid")
		}
	}
	for _, option := range []json.RawMessage{search.Filters, search.RankingOptions} {
		if len(option) == 0 {
			continue
		}
		trimmed := bytes.TrimSpace(option)
		if len(trimmed) == 0 || trimmed[0] != '{' || len(option) > 16<<10 || !json.Valid(option) {
			return errors.New("AI file search filters and ranking options must be bounded JSON objects")
		}
	}
	return nil
}

// validVectorStoreID recognizes an opaque provider resource identifier without treating it as a URL.
func validVectorStoreID(id string) bool {
	if !strings.HasPrefix(id, "vs_") || len(id) < 4 || len(id) > 200 {
		return false
	}
	for _, value := range id[3:] {
		if !(value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '_' || value == '-') {
			return false
		}
	}
	return true
}

// tool converts authorized configuration to the Responses API's native tool definition.
func (search HostedFileSearch) tool() any {
	return struct {
		Type           string          `json:"type"`
		VectorStoreIDs []string        `json:"vector_store_ids"`
		MaxNumResults  uint8           `json:"max_num_results,omitempty"`
		Filters        json.RawMessage `json:"filters,omitempty"`
		RankingOptions json.RawMessage `json:"ranking_options,omitempty"`
	}{"file_search", search.VectorStoreIDs, search.MaxResults, search.Filters, search.RankingOptions}
}

// HostedFileSearchCall is a terminal provider receipt. Results are supplied only when requested.
type HostedFileSearchCall struct {
	ID      string            `json:"id"`
	Status  string            `json:"status"`
	Queries []string          `json:"queries"`
	Results []json.RawMessage `json:"results,omitempty"`
}

// FileCitation names a provider file without making the provider identifier a public link.
type FileCitation struct {
	FileID string `json:"fileId"`
	Title  string `json:"title"`
	Index  int    `json:"index"`
}

// appendFileCitations preserves bounded file references from provider text annotations.
func appendFileCitations(citations []FileCitation, annotations []json.RawMessage) ([]FileCitation, error) {
	for _, raw := range annotations {
		var item struct {
			Type, Filename string
			FileID         string `json:"file_id"`
			Index          *int
		}
		if json.Unmarshal(raw, &item) != nil || item.Type != "file_citation" || item.FileID == "" ||
			len(item.FileID) > 200 || item.Index == nil || *item.Index < 0 {
			continue
		}
		if len(citations) >= 100 {
			return nil, errors.New("AI provider returned too many file citations")
		}
		title := []rune(strings.TrimSpace(item.Filename))
		if len(title) == 0 {
			continue
		}
		citations = append(citations, FileCitation{FileID: item.FileID, Title: string(title[:min(800, len(title))]), Index: *item.Index})
	}
	return citations, nil
}

// parseHostedFileSearch bounds the provider's receipt before persisting queries or retrieved text.
func parseHostedFileSearch(raw json.RawMessage) (HostedFileSearchCall, bool) {
	var call HostedFileSearchCall
	if len(raw) > 64<<10 || json.Unmarshal(raw, &call) != nil ||
		call.ID == "" || len(call.ID) > 200 || call.Queries == nil || len(call.Results) > 50 {
		return HostedFileSearchCall{}, false
	}
	return call, true
}

// hostedToolLimit applies the smallest configured ceiling to the provider's combined hosted-tool budget.
func (request Request) hostedToolLimit() uint8 {
	var limit uint8
	if request.FileSearch != nil && request.WebSearch != nil {
		limit = min(request.FileSearch.MaxCalls, request.WebSearch.MaxCalls)
	} else if request.FileSearch != nil {
		limit = request.FileSearch.MaxCalls
	} else if request.WebSearch != nil {
		limit = request.WebSearch.MaxCalls
	}
	if request.ImageGeneration != nil {
		if limit == 0 {
			return request.ImageGeneration.MaxCalls
		}
		limit = min(limit, request.ImageGeneration.MaxCalls)
	}
	return limit
}
