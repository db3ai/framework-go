package ai

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// TestSharedEmbeddingPassages compares the full provider input, token count and source slice for each edition case.
func TestSharedEmbeddingPassages(t *testing.T) {
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		t.Skip("set DB3_CONTRACTS_DIR to run the shared embedding passage fixture")
	}
	data, err := os.ReadFile(filepath.Join(directory, "fixtures", "embedding-passages-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct {
			Name    string
			Text    string
			Options EmbeddingTextChunkOptions
			Chunks  []EmbeddingTextChunk
			Error   string
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil || len(fixture.Cases) == 0 {
		t.Fatalf("invalid embedding passage fixture: %v", err)
	}
	for _, sample := range fixture.Cases {
		t.Run(sample.Name, func(t *testing.T) {
			chunks, err := ChunkEmbeddingText(sample.Text, sample.Options)
			if sample.Error != "" {
				if err == nil || err.Error() != sample.Error {
					t.Fatalf("error = %v, want %q", err, sample.Error)
				}
				return
			}
			if err != nil || len(chunks) != len(sample.Chunks) {
				t.Fatalf("received %d chunks, want %d: %v", len(chunks), len(sample.Chunks), err)
			}
			for index, chunk := range chunks {
				if want := sample.Chunks[index]; !reflect.DeepEqual(chunk, want) {
					gotJSON, _ := json.Marshal(chunk)
					wantJSON, _ := json.Marshal(want)
					t.Fatalf("chunk %d:\nreceived %s\nexpected %s", index, gotJSON, wantJSON)
				}
			}
		})
	}
}
