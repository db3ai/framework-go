package billing

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
)

type creditBucket struct {
	MinorPerCredit float64
	Markup         float64
	Label          string
	Packs          map[string]creditPack
	TopUpBelow     int64
}

type creditPack struct {
	Amount  int64
	Credits uint32
}

// parseCreditBuckets reads the configured credit packs and each bucket's optional cost conversion.
func parseCreditBuckets(data json.RawMessage) (map[string]creditBucket, error) {
	var raw map[string]json.RawMessage
	if len(data) > 0 {
		if err := json.Unmarshal(data, &raw); err != nil {
			return nil, errors.New("db3/billing.json credits must be an object")
		}
	}
	buckets := make(map[string]creditBucket, len(raw))
	for bucket, value := range raw {
		var input map[string]json.RawMessage
		if err := json.Unmarshal(value, &input); err != nil || input == nil || !priceKey.MatchString(bucket) || len(bucket) > 120 {
			return nil, fmt.Errorf("invalid credit bucket %q", bucket)
		}
		var config creditBucket
		if fromCost, exists := input["fromCost"]; exists {
			var rate struct{ MinorPerCredit, Markup *float64 }
			if err := json.Unmarshal(fromCost, &rate); err != nil || rate.MinorPerCredit == nil || rate.Markup == nil ||
				*rate.MinorPerCredit <= 0 || *rate.MinorPerCredit > maxSafeAmount ||
				math.Trunc(*rate.MinorPerCredit) != *rate.MinorPerCredit || *rate.Markup < 0 || *rate.Markup > 10 {
				return nil, fmt.Errorf("invalid credit cost conversion for %q", bucket)
			}
			config.MinorPerCredit, config.Markup = *rate.MinorPerCredit, *rate.Markup
		}
		if label, exists := input["label"]; exists && json.Unmarshal(label, &config.Label) != nil {
			return nil, fmt.Errorf("invalid credit bucket label for %q", bucket)
		}
		packs, err := parseCreditPacks(input["packs"], bucket, config.Label)
		if err != nil {
			return nil, err
		}
		config.Packs = packs
		if value, exists := input["autoTopUp"]; exists {
			var rule struct {
				Below *float64
				Pack  string
			}
			if err := json.Unmarshal(value, &rule); err != nil || rule.Below == nil || *rule.Below < 0 ||
				*rule.Below > maxSafeAmount || math.Trunc(*rule.Below) != *rule.Below || packs[rule.Pack].Credits == 0 {
				return nil, fmt.Errorf("invalid credit top-up rule for %q", bucket)
			}
			config.TopUpBelow = int64(*rule.Below)
		}
		buckets[bucket] = config
	}
	return buckets, nil
}

// parseCreditPacks validates the amount and prepaid credit quantity for each pack.
func parseCreditPacks(data json.RawMessage, bucket, label string) (map[string]creditPack, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var raw map[string]struct {
		Amount  *float64
		Credits *float64
	}
	if err := json.Unmarshal(data, &raw); err != nil || raw == nil || len(raw) > 0 && strings.TrimSpace(label) == "" {
		return nil, fmt.Errorf("invalid credit packs for %q", bucket)
	}
	packs := make(map[string]creditPack, len(raw))
	for key, pack := range raw {
		if !priceKey.MatchString(key) || !validReference(key) || pack.Amount == nil || pack.Credits == nil ||
			*pack.Amount < 0 || *pack.Amount > maxSafeAmount || math.Trunc(*pack.Amount) != *pack.Amount ||
			*pack.Credits < 1 || *pack.Credits > math.MaxUint32 || math.Trunc(*pack.Credits) != *pack.Credits {
			return nil, fmt.Errorf("invalid credit pack %s in %q", key, bucket)
		}
		packs[key] = creditPack{Amount: int64(*pack.Amount), Credits: uint32(*pack.Credits)}
	}
	return packs, nil
}

// CreditsForCost rounds priced provider work in minor units up to the configured credit amount.
func (pricing Pricing) CreditsForCost(bucket string, costMinor float64) (uint32, error) {
	rate, exists := pricing.credits[bucket]
	if !exists || rate.MinorPerCredit == 0 {
		return 0, fmt.Errorf("credit bucket %q has no cost conversion", bucket)
	}
	if math.IsNaN(costMinor) || math.IsInf(costMinor, 0) || costMinor < 0 {
		return 0, errors.New("cost must be a finite number of minor units, 0 or more")
	}
	if costMinor == 0 {
		return 0, nil
	}
	credits := max(1, math.Ceil(costMinor*(1+rate.Markup)/rate.MinorPerCredit-1e-9))
	if credits > math.MaxUint32 {
		return 0, errors.New("cost exceeds the supported credit receipt range")
	}
	return uint32(credits), nil
}
