package notes

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf16"

	"github.com/db3ai/framework-go/ai"
)

// AgentCatalog describes the Notes assistant, the review policy and its reusable tool.
func AgentCatalog(files ai.FileAgentStore) (ai.AgentCatalog, error) {
	agents, err := files.DescribeAgents(NoteReviewSpec())
	if err != nil {
		return ai.AgentCatalog{}, err
	}
	agents = append(agents, ai.DescribeCodeAgent(noteAssistant, noteAssistantTurns, savedNoteTool()))
	if codingWorkspace() != "" {
		agents = append(agents, noteFileEditorDescription())
	}
	tool := NoteWordCountTool()
	return ai.NewAgentCatalog(agents, []ai.CatalogTool{{ToolDefinition: tool.ToolDefinition, Title: "Count words"}}), nil
}

// NoteReviewSpec applies app-owned reply and tool policy to the editable review files.
func NoteReviewSpec() ai.AgentSpec {
	return ai.AgentSpec{
		Name: "note-review", From: "note-review",
		BuildInstructions: noteReviewInstructions,
		SelectTools:       noteReviewTools,
	}
}

// noteReviewInstructions appends the reply policy to the latest rendered file prompt.
func noteReviewInstructions(_ context.Context, input ai.AgentSpecInput[string]) (string, error) {
	return input.Base + "\nWhen asked for a count, begin with the number.", nil
}

// noteReviewTools keeps the excerpt review limited to the registered word-count tool.
func noteReviewTools(input ai.AgentSpecInput[[]ai.Tool]) []ai.Tool {
	for _, tool := range input.Base {
		if tool.Name == "note_word_count" {
			return []ai.Tool{tool}
		}
	}
	return nil
}

// NoteWordCountTool counts words in a caller-supplied excerpt.
func NoteWordCountTool() ai.Tool {
	return ai.Tool{
		Title: "Count words",
		ToolDefinition: ai.ToolDefinition{
			Name: "note_word_count", Description: "Count words separated by ASCII whitespace in the supplied text.",
			Parameters: json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"text":{"type":"string","maxLength":20000}},"required":["text"],"additionalProperties":false}`),
		},
		Call: countNoteWords,
	}
}

// countNoteWords validates the argument and uses the same whitespace set in every edition.
func countNoteWords(_ context.Context, arguments json.RawMessage) (any, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(arguments, &fields) != nil || len(fields) != 1 {
		return nil, errors.New("note_word_count accepts one text field")
	}
	var text *string
	if json.Unmarshal(fields["text"], &text) != nil || text == nil || len(utf16.Encode([]rune(*text))) > 20_000 {
		return nil, errors.New("note_word_count requires bounded text")
	}
	words := strings.FieldsFunc(*text, func(ch rune) bool { return strings.ContainsRune("\t\n\v\f\r ", ch) })
	return map[string]int{"count": len(words)}, nil
}
