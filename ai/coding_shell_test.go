package ai

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// TestShellProviderLimits verifies the request identity survives local truncation of both streams.
func TestShellProviderLimits(t *testing.T) {
	tool, err := NewCodingShell(func(context.Context, string) (CodingCommandResult, error) {
		return CodingCommandResult{Stdout: "abcdef", Stderr: "uvwxyz"}, nil
	}, CodingShellOptions{MaxOutputLength: 4})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{"commands":["build"],"max_output_length":18}`, `{"commands":["build"],"max_output_length":0}`, `{"commands":["build"]}`} {
		call, err := readShellCall("build-id", "completed", json.RawMessage(raw))
		if err != nil {
			t.Fatal(err)
		}
		out, err := tool.Call(context.Background(), call.Argument)
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		wire := shellOutputWire(call.ID, string(data)).(map[string]any)
		var request struct {
			Limit *int `json:"max_output_length"`
		}
		if err := json.Unmarshal([]byte(raw), &request); err != nil {
			t.Fatal(err)
		}
		limit, present := wire["max_output_length"]
		if wire["call_id"] != "build-id" || present != (request.Limit != nil) || present && limit != *request.Limit {
			t.Fatalf("wrong metadata: %v", wire)
		}
		item := wire["output"].([]map[string]any)[0]
		if present && limit == 0 {
			if item["stdout"] != "" || item["stderr"] != "" {
				t.Fatal("zero-length output leaked")
			}
		} else if !strings.Contains(item["stdout"].(string), "2 characters omitted") || !strings.Contains(item["stderr"].(string), "2 characters omitted") {
			t.Fatalf("unbounded output: %v", item)
		}
	}
}
