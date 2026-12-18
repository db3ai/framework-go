package ai

import (
	_ "embed"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// pinnedRatesJSON is generated from the pinned TypeScript rate tables.
//
//go:embed pinned-pricing.json
var pinnedRatesJSON []byte

var pinnedRates = decodePinnedRates()
var modelDateSuffix = regexp.MustCompile(`-[0-9]{4}-[0-9]{2}-[0-9]{2}$`)

type pinnedCatalog struct {
	Version     string                     `json:"version"`
	Models      map[string]pinnedTextRate  `json:"models"`
	Images      map[string]pinnedImageRate `json:"images"`
	HostedTools map[string]float64         `json:"hostedTools"`
}

type pinnedTextRate struct {
	Input         float64                     `json:"inputUSDPer1M"`
	Cached        *float64                    `json:"cachedInputUSDPer1M"`
	Output        *float64                    `json:"outputUSDPer1M"`
	CacheWrite    *float64                    `json:"cacheWriteInputMultiplier"`
	CacheWrite12h *float64                    `json:"cacheWrite12hInputMultiplier"`
	LongContext   *uint64                     `json:"longContextInputTokenThreshold"`
	LongInput     *float64                    `json:"longContextInputMultiplier"`
	LongOutput    *float64                    `json:"longContextOutputMultiplier"`
	Tiers         map[string]float64          `json:"serviceTierMultipliers"`
	TierChanges   map[string]pinnedTierChange `json:"serviceTierMultiplierChanges"`
}

type pinnedTierChange struct {
	EffectiveAt time.Time `json:"effectiveAt"`
	Multiplier  float64   `json:"multiplier"`
}

type pinnedImageRate struct {
	Text        float64  `json:"textInputUSDPer1M"`
	CachedText  *float64 `json:"cachedTextInputUSDPer1M"`
	Image       float64  `json:"imageInputUSDPer1M"`
	CachedImage *float64 `json:"cachedImageInputUSDPer1M"`
	Output      float64  `json:"imageOutputUSDPer1M"`
}

// decodePinnedRates loads the build-time asset shared with the Rust edition.
func decodePinnedRates() pinnedCatalog {
	var result pinnedCatalog
	if err := json.Unmarshal(pinnedRatesJSON, &result); err != nil {
		panic("invalid embedded db3 AI rates: " + err.Error())
	}
	return result
}

// canonicalPricedModel resolves dated snapshots and the pinned GPT-5.6 alias.
func canonicalPricedModel(model string) string {
	model = modelDateSuffix.ReplaceAllString(model, "")
	if model == "gpt-5.6" {
		return "gpt-5.6-sol"
	}
	return model
}

// estimate prices one observed request at the applicable tier, including cache and context dimensions.
func (price pinnedTextRate) estimate(usage TokenUsage, tier string, asOf time.Time) *float64 {
	input := tokenValue(usage.InputTokens)
	output := tokenValue(usage.OutputTokens)
	if input == nil || (price.Output != nil && output == nil) || *input+valueOr(output, 0) == 0 {
		return nil
	}
	multiplier := 1.0
	if tier != "default" {
		var known bool
		multiplier, known = price.Tiers[tier]
		if change, ok := price.TierChanges[tier]; ok && !asOf.Before(change.EffectiveAt) {
			multiplier, known = change.Multiplier, true
		}
		if !known {
			return nil
		}
	}
	cached := min(valueOr(tokenValue(usage.CachedTokens), 0), *input)
	written := min(valueOr(tokenValue(usage.CacheWriteTokens), 0), *input-cached)
	written12h := valueOr(usage.CacheWrite12hTokens, 0)
	if written12h > written || (written > 0 && price.CacheWrite == nil) || (written12h > 0 && price.CacheWrite12h == nil) {
		return nil
	}
	inputMultiplier, outputMultiplier := 1.0, 1.0
	if price.LongContext != nil && *input > *price.LongContext {
		inputMultiplier, outputMultiplier = valueOr(price.LongInput, 1), valueOr(price.LongOutput, 1)
	}
	inputRate := price.Input * inputMultiplier
	cachedRate := valueOr(price.Cached, price.Input) * inputMultiplier
	writtenRate := inputRate * valueOr(price.CacheWrite, 1)
	written12hRate := inputRate * valueOr(price.CacheWrite12h, 1)
	outputRate := valueOr(price.Output, 0) * outputMultiplier
	cost := float64(*input-cached-written)*inputRate + float64(cached)*cachedRate +
		float64(written-written12h)*writtenRate + float64(written12h)*written12hRate +
		float64(valueOr(output, 0))*outputRate
	return roundedUSD(cost * multiplier / 1_000_000)
}

// estimate prices reported image modalities, including each kind of cached input.
func (price pinnedImageRate) estimate(usage TokenUsage) *float64 {
	text, image, output := usage.InputTextTokens, usage.InputImageTokens, usage.OutputImageTokens
	if text == nil || image == nil || output == nil {
		return nil
	}
	cachedText := min(valueOr(usage.CachedTextTokens, 0), *text)
	cachedImage := min(valueOr(usage.CachedImageTokens, 0), *image)
	cost := float64(*text-cachedText)*price.Text + float64(cachedText)*valueOr(price.CachedText, price.Text) +
		float64(*image-cachedImage)*price.Image + float64(cachedImage)*valueOr(price.CachedImage, price.Image) +
		float64(*output)*price.Output
	return roundedUSD(cost / 1_000_000)
}

// reportedProviderCost accepts billed amounts only from the providers with that wire contract.
func reportedProviderCost(provider string, values map[string]json.RawMessage) *float64 {
	var raw json.RawMessage
	divisor := 1.0
	switch provider {
	case "openrouter":
		raw = values["cost"]
	case "xai":
		raw = values["cost_in_usd_ticks"]
		divisor = 10_000_000_000
	default:
		return nil
	}
	amount := string(raw)
	if len(raw) == 0 {
		return nil
	}
	if raw[0] == '"' && json.Unmarshal(raw, &amount) != nil {
		return nil
	}
	cost, err := strconv.ParseFloat(strings.TrimSpace(amount), 64)
	if err != nil {
		return nil
	}
	return roundedUSD(cost / divisor)
}

// valueOr keeps explicit zero measurements and rates distinct from absent values.
func valueOr[T any](value *T, fallback T) T {
	if value == nil {
		return fallback
	}
	return *value
}

// firstMeasuredCount selects the earliest usable provider counter.
func firstMeasuredCount(counts ...*uint64) *uint64 {
	for _, count := range counts {
		if count != nil {
			return count
		}
	}
	return nil
}
