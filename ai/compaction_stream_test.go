package ai

import (
	"encoding/json"
	"strings"
	"testing"
)

// TestResponsesCompactionStream retains private context from a confirmed stream alongside visible deltas.
func TestResponsesCompactionStream(t *testing.T) {
	const checkpoint = `{"type":"compaction","id":"cmp_stream","encrypted_content":"synthetic-prefix"}`
	const reasoning = `{"type":"reasoning","id":"rs_stream","summary":[],"encrypted_content":"synthetic-reasoning"}`
	const reply = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Ready."}]}`
	terminal := `{"type":"response.completed","response":{"status":"completed","output":[` + checkpoint + "," + reasoning + "," + reply + "]}}"
	wire := "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Ready.\"}\n\n" + "data: " + terminal + "\n\n"
	var visible string
	output, err := new(ChatProvider).readResponsesStream(t.Context(), strings.NewReader(wire), Request{Model: "fixture"}, func(text string) error {
		visible += text
		return nil
	})
	if err != nil || visible != "Ready." || string(output.compaction) != checkpoint ||
		len(output.responses) != 2 || string(output.responses[0]) != reasoning {
		t.Fatalf("the terminal stream did not retain its private model input (%v)", err)
	}
	public, err := json.Marshal(output)
	if err != nil || strings.Contains(string(public), "synthetic-") {
		t.Fatal("private model input appeared in the serialized assistant message")
	}
}
