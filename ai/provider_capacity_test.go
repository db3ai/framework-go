package ai

import (
	"encoding/json"
	"testing"
)

// TestImageCapacityPreservesLearnedWindows verifies upgrades keep already observed limits.
func TestImageCapacityPreservesLearnedWindows(t *testing.T) {
	var capacity providerCapacity
	legacy := `[{"limit":12,"remaining":7,"resetAt":1000},{},{}]`
	if err := json.Unmarshal([]byte(legacy), &capacity); err != nil {
		t.Fatal(err)
	}
	defaults := defaultProviderCapacity("openai", "images", "gpt-image-2-20261201")
	capacity.observe(nil, defaults, 100, 200)
	if *capacity[0].Limit != 12 || *capacity[0].Remaining != 6 || *capacity[0].ResetAt != 1000 {
		t.Fatalf("the fallback displaced a provider window: %+v", capacity[0])
	}
	if *capacity[1].Remaining != 99_900 {
		t.Fatalf("expected the token estimate to draw from the default, got %d", *capacity[1].Remaining)
	}
	capacity.observe(nil, defaults, 100, 1001)
	if *capacity[0].Remaining != 11 || *capacity[0].ResetAt != 61_001 {
		t.Fatalf("the expired window did not refill at the learned limit: %+v", capacity[0])
	}
}

// TestImageCapacityPolicyScope verifies a versioned update applies only to its provider, endpoint and model family.
func TestImageCapacityPolicyScope(t *testing.T) {
	const model = "gpt-image-2.5-flare-20260901"
	var capacity providerCapacity
	for _, choice := range [][2]string{{"openrouter", "images"}, {"openai", "responses"}} {
		if capacity.applyDefaults(defaultProviderCapacity(choice[0], choice[1], model), 200) {
			t.Fatalf("an OpenAI image policy applied to %v", choice)
		}
	}
	capacity[0].DefaultSource = "local:gpt-image-2.5-flare:conservative"
	empty := uint64(0)
	capacity[0].Remaining = &empty
	defaults := defaultProviderCapacity("openai", "images", model)
	capacity.observe(nil, defaults, 100, 200)
	if *capacity[0].Limit != 100 || *capacity[0].Remaining != 99 || capacity[1].Remaining != nil {
		t.Fatalf("the current Flare policy should track requests only: %+v", capacity)
	}
}
