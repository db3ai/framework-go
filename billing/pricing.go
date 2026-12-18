// Package billing records metered usage and calculates invoice previews in minor units.
package billing

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
)

const maxSafeAmount = 1<<53 - 1

var (
	currencyCode = regexp.MustCompile(`^[a-z]{3}$`)
	priceKey     = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)
)

// Price describes a configured monthly, daily or counted-use price.
type Price struct {
	Per    string
	Amount int64
	Label  string
}

// Pricing holds metered prices, the fee and credit rates from the application's billing file.
type Pricing struct {
	currency             string
	prices               map[string]Price
	fee                  Price
	credits              map[string]creditBucket
	plans                map[string]billingPlan
	graceDays            int64
	newAccountSpendLimit int64
}

// ParsePricing reads the metered part of db3/billing.json with safe integer amounts.
func ParsePricing(data []byte) (Pricing, error) {
	var root map[string]json.RawMessage
	if err := json.Unmarshal(data, &root); err != nil || root == nil {
		return Pricing{}, errors.New("db3/billing.json must be an object")
	}
	var currency string
	if err := json.Unmarshal(root["currency"], &currency); err != nil || !currencyCode.MatchString(currency) {
		return Pricing{}, errors.New("db3/billing.json currency must be a lower-case three-letter code")
	}
	var prices map[string]json.RawMessage
	if err := json.Unmarshal(root["prices"], &prices); err != nil || prices == nil {
		return Pricing{}, errors.New("db3/billing.json prices must be an object")
	}
	result := Pricing{currency: currency, prices: make(map[string]Price, len(prices))}
	for key, raw := range prices {
		if !priceKey.MatchString(key) {
			return Pricing{}, fmt.Errorf("invalid billing price key %q", key)
		}
		price, err := parsePrice(raw, key)
		if err != nil {
			return Pricing{}, err
		}
		switch price.Per {
		case "month", "day", "use":
			result.prices[key] = price
		default:
			return Pricing{}, fmt.Errorf("billing price %s must be per month, day or use", key)
		}
	}
	if raw, exists := root["platformFee"]; exists {
		fee, err := parsePrice(raw, platformFee)
		if err != nil {
			return Pricing{}, err
		}
		result.fee = fee
	}
	credits, err := parseCreditBuckets(root["credits"])
	if err != nil {
		return Pricing{}, err
	}
	result.credits = credits
	result.plans, err = parseBillingPlans(root["plans"], result)
	if err != nil {
		return Pricing{}, err
	}
	for key, field := range map[string]*int64{"graceDays": &result.graceDays, "newAccountSpendLimit": &result.newAccountSpendLimit} {
		if raw, exists := root[key]; exists {
			var amount *float64
			if err := json.Unmarshal(raw, &amount); err != nil || amount == nil || *amount < 0 || *amount > maxSafeAmount || math.Trunc(*amount) != *amount {
				return Pricing{}, fmt.Errorf("db3/billing.json %s must be a nonnegative integer", key)
			}
			*field = int64(*amount)
		}
	}
	return result, nil
}

// parsePrice validates the shared label and integer amount fields of a price or fee.
func parsePrice(data json.RawMessage, key string) (Price, error) {
	var raw struct {
		Per    json.RawMessage
		Amount *float64
		Label  string
	}
	if err := json.Unmarshal(data, &raw); err != nil || raw.Amount == nil ||
		*raw.Amount < 0 || *raw.Amount > maxSafeAmount || math.Trunc(*raw.Amount) != *raw.Amount ||
		strings.TrimSpace(raw.Label) == "" {
		return Price{}, fmt.Errorf("billing price %s requires a label and a nonnegative integer amount", key)
	}
	var per string
	_ = json.Unmarshal(raw.Per, &per)
	return Price{Per: per, Amount: int64(*raw.Amount), Label: raw.Label}, nil
}

// price resolves a configured price and refuses to understate a preview with missing pricing.
func (pricing Pricing) price(key string) (Price, error) {
	price, found := pricing.prices[key]
	if !found {
		return Price{}, fmt.Errorf("billing price %s is not in db3/billing.json", key)
	}
	return price, nil
}
