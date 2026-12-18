package ai

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestSharedProviderPricing proves the packaged calculator against the pinned TypeScript cases.
func TestSharedProviderPricing(t *testing.T) {
	directory := os.Getenv("DB3_CONTRACTS_DIR")
	if directory == "" {
		t.Skip("DB3_CONTRACTS_DIR selects the shared edition fixtures")
	}
	data, err := os.ReadFile(filepath.Join(directory, "fixtures", "provider-pricing-v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var examples []struct {
		Name, Model string
		AsOf        time.Time
		Image       bool
		Usage       TokenUsage
		Cost        *float64 `json:"costUSD"`
	}
	if err := json.Unmarshal(data, &examples); err != nil {
		t.Fatal(err)
	}
	for _, example := range examples {
		t.Run(example.Name, func(t *testing.T) {
			var cost *float64
			model := canonicalPricedModel(example.Model)
			if example.Image {
				if price, known := pinnedRates.Images[model]; known {
					cost = price.estimate(example.Usage)
				}
			} else if price, known := pinnedRates.Models[model]; known {
				tier := example.Usage.ServiceTier
				if tier == "" {
					tier = "default"
				}
				cost = price.estimate(example.Usage, tier, example.AsOf)
			}
			if (cost == nil) != (example.Cost == nil) || cost != nil && *cost != *example.Cost {
				t.Fatalf("price = %v, want %v", valueOr(cost, -1), valueOr(example.Cost, -1))
			}
		})
	}
}

// TestProviderUsagePricesTheObservedAccount verifies wire precedence and unconfirmed tier behavior.
func TestProviderUsagePricesTheObservedAccount(t *testing.T) {
	model := `"gpt-6.2-sol-2026-11-21"`
	usage := `{"input_tokens":100,"output_tokens":20,"cost":"0.12345678","cost_in_usd_ticks":"9876543210"}`
	for _, example := range []struct {
		provider, reported, requested, raw, source string
		cost                                       float64
	}{
		{"openai", `"fast"`, "default", usage, "catalog:" + pinnedRates.Version, 0.0008},
		{"openai", "", "fast", usage, "", -1},
		{"openrouter", "", "", usage, "provider_reported", 0.12345678},
		{"openrouter", "", "", `{"input_tokens":100,"output_tokens":20}`, "", -1},
		{"openrouter", "", "", `{"cost":0}`, "provider_reported", 0},
		{"xai", "", "", usage, "provider_reported", 0.98765432},
		{"groq", "", "", usage, "", -1},
	} {
		provider := &ChatProvider{name: example.provider}
		measured := provider.modelUsage(json.RawMessage(example.raw), json.RawMessage(model),
			json.RawMessage(example.reported), "unlisted-fallback", example.requested, responsesUsage)
		if valueOr(measured.CostUSD, -1) != example.cost || measured.CostSource != example.source {
			t.Errorf("%+v: measured %#v", example, measured)
		}
	}
}

// TestHostedCostKeepsThePricedPortion retains known rates alongside an unpriced hosted action.
func TestHostedCostKeepsThePricedPortion(t *testing.T) {
	items := []json.RawMessage{
		json.RawMessage(`{"type":"web_search_call","id":"search","status":"completed","action":{"type":"search"}}`),
		json.RawMessage(`{"type":"web_search_call","id":"search","status":"completed","action":{"type":"search"}}`),
		json.RawMessage(`{"type":"web_search_call","id":"find","status":"completed","action":{"type":"find_in_page"}}`),
		json.RawMessage(`{"type":"image_generation_call","id":"image","status":"completed"}`),
	}
	modelCost := 0.004
	provider := &ChatProvider{name: "openai"}
	searches, _, usage, err := provider.hostedOutput(items, &TokenUsage{CostUSD: &modelCost})
	if err != nil || len(searches) != 2 || usage.CostUSD != nil || valueOr(usage.KnownCostUSD, -1) != 0.014 {
		t.Fatalf("hosted evidence: %+v, usage: %+v, error: %v", searches, usage, err)
	}
	provider = &ChatProvider{name: "openrouter"}
	_, _, usage, err = provider.hostedOutput(items, &TokenUsage{CostUSD: &modelCost, CostSource: "provider_reported"})
	if err != nil || valueOr(usage.CostUSD, -1) != modelCost {
		t.Fatalf("provider bill changed: %+v, error: %v", usage, err)
	}
}
