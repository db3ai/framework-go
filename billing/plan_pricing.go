package billing

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

type billingPlan struct {
	label, price, bonusBucket string
	credits                   map[string]uint32
	upfront                   bool
}

// parseBillingPlans validates monthly prices and preserves the first configured credit bucket for coupons.
func parseBillingPlans(data json.RawMessage, pricing Pricing) (map[string]billingPlan, error) {
	var input map[string]json.RawMessage
	if len(data) != 0 && json.Unmarshal(data, &input) != nil {
		return nil, errors.New("db3/billing.json plans must be an object")
	}
	plans := make(map[string]billingPlan, len(input))
	for key, value := range input {
		var raw struct {
			Label, Price string
			Credits      json.RawMessage
			Upfront      json.RawMessage
		}
		if !priceKey.MatchString(key) || len(key) > 120 || json.Unmarshal(value, &raw) != nil ||
			strings.TrimSpace(raw.Label) == "" || pricing.prices[raw.Price].Per != "month" {
			return nil, fmt.Errorf("billing plan %q requires a label and a configured month price", key)
		}
		credits, first, err := parsePlanCredits(raw.Credits, pricing.credits)
		if err != nil {
			return nil, fmt.Errorf("billing plan %q: %w", key, err)
		}
		var upfront *bool
		if len(raw.Upfront) != 0 && (json.Unmarshal(raw.Upfront, &upfront) != nil || upfront == nil) {
			return nil, fmt.Errorf("billing plan %q upfront must be true or false", key)
		}
		plans[key] = billingPlan{label: raw.Label, price: raw.Price, bonusBucket: first, credits: credits, upfront: upfront != nil && *upfront}
	}
	return plans, nil
}

// parsePlanCredits keeps JSON property order and gives integer-index bucket names the same precedence as Object.keys.
func parsePlanCredits(data json.RawMessage, buckets map[string]creditBucket) (map[string]uint32, string, error) {
	credits := make(map[string]uint32)
	if len(data) == 0 || bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return credits, "", nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if start, err := decoder.Token(); err != nil || start != json.Delim('{') {
		return nil, "", errors.New("credits must be an object")
	}
	var first string
	firstIndex := uint64(math.MaxUint32)
	for decoder.More() {
		token, err := decoder.Token()
		bucket, valid := token.(string)
		if err != nil || !valid {
			return nil, "", errors.New("credits must name configured buckets")
		}
		var quantity *float64
		_, configured := buckets[bucket]
		if err := decoder.Decode(&quantity); !configured || err != nil || quantity == nil || *quantity < 1 ||
			*quantity > math.MaxUint32 || math.Trunc(*quantity) != *quantity {
			return nil, "", fmt.Errorf("credits.%s requires a configured bucket and a positive integer amount", bucket)
		}
		credits[bucket] = uint32(*quantity)
		if index, err := strconv.ParseUint(bucket, 10, 32); err == nil && strconv.FormatUint(index, 10) == bucket && index < firstIndex {
			first, firstIndex = bucket, index
		} else if first == "" {
			first = bucket
		}
	}
	return credits, first, nil
}
