package ai

import (
	"encoding/json"
	"errors"
)

const webSearchName = "web_search_call"

// HostedWebSearch configures provider-run search on a Responses connection.
// The application sets this capability and the maximum number of actions per response.
type HostedWebSearch struct {
	ContextSize string
	MaxCalls    uint8
}

// validate checks the trusted capability before any provider request can be sent.
func (search HostedWebSearch) validate() error {
	switch search.ContextSize {
	case "", "low", "medium", "high":
	default:
		return errors.New("AI hosted search requires a known context size")
	}
	if search.MaxCalls < 1 || search.MaxCalls > 8 {
		return errors.New("AI hosted search requires between one and eight actions")
	}
	return nil
}

// HostedSearchCall records a terminal provider action for history and display.
type HostedSearchCall struct {
	ID     string          `json:"id"`
	Status string          `json:"status"`
	Action json.RawMessage `json:"action"`
}

// hostedOutput reads each terminal action once and tracks observed billing even when output later fails.
func (provider *ChatProvider) hostedOutput(output []json.RawMessage, usage *TokenUsage) ([]HostedSearchCall, []HostedFileSearchCall, *TokenUsage, error) {
	var searches []HostedSearchCall
	var files []HostedFileSearchCall
	var malformed bool
	var pricedFees float64
	unknownFee := false
	seen := make(map[string]bool)
	for _, raw := range output {
		var item struct {
			Type, ID, Status, Name string
			Action                 json.RawMessage
		}
		if json.Unmarshal(raw, &item) != nil || seen[item.ID] {
			continue
		}
		if item.Status != "completed" && item.Status != "failed" && item.Status != "incomplete" {
			continue
		}
		name := item.Type
		switch item.Type {
		case webSearchName:
			var action struct {
				Type    string
				Sources []json.RawMessage
			}
			if item.ID == "" || len(item.ID) > 200 || len(item.Action) > 64<<10 ||
				json.Unmarshal(item.Action, &action) != nil || len(action.Sources) > 100 {
				malformed = true
				continue
			}
			switch action.Type {
			case "search", "open_page", "find_in_page":
			default:
				malformed = true
				continue
			}
			searches = append(searches, HostedSearchCall{ID: item.ID, Status: item.Status, Action: item.Action})
			seen[item.ID] = true
			if action.Type != "search" {
				continue
			}
		case fileSearchName:
			call, valid := parseHostedFileSearch(raw)
			if !valid {
				malformed = true
			} else {
				files = append(files, call)
			}
		case "image_generation_call":
		case "hosted_tool_call":
			name = item.Name
		default:
			continue
		}
		if item.ID == "" || len(item.ID) > 200 || name == "" || len(name) > 100 {
			continue
		}
		seen[item.ID] = true
		if rate, known := pinnedRates.HostedTools[name]; known && provider.name == "openai" {
			pricedFees += rate
		} else {
			unknownFee = true
		}
	}
	if pricedFees > 0 || unknownFee || malformed {
		if usage == nil {
			usage = &TokenUsage{}
		}
		if usage.CostSource != "provider_reported" {
			modelCost := usage.CostUSD
			usage.KnownCostUSD = roundedUSD(valueOr(modelCost, 0) + pricedFees)
			if modelCost == nil || unknownFee || malformed {
				usage.CostUSD, usage.CostSource = nil, ""
			} else {
				usage.CostUSD = usage.KnownCostUSD
			}
		}
	}
	if malformed || len(searches)+len(files) > 8 {
		return nil, nil, usage, errors.New("AI provider returned invalid hosted search metadata")
	}
	return searches, files, usage, nil
}
