package billing

import (
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf16"
)

const (
	// MonthHours is the largest number of hours charged at one monthly price on one resource.
	MonthHours  = 672
	hourMillis  = 3_600_000
	dayMillis   = 86_400_000
	platformFee = "platform-fee"
)

// Period bounds billed usage to the half-open UTC range [Start, End).
type Period struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
}

// Span records the interval during which a resource used a monthly or daily price.
type Span struct {
	ResourceID string
	Price      string
	StartedAt  time.Time
	EndedAt    *time.Time
}

// Use records one globally keyed occurrence of a counted price.
type Use struct {
	Key      string
	Price    string
	Quantity uint32
	At       time.Time
}

// InvoiceLine is one resource charge, counted price total or platform fee.
type InvoiceLine struct {
	Price      string `json:"price"`
	Label      string `json:"label"`
	ResourceID string `json:"resourceId,omitempty"`
	Quantity   int64  `json:"quantity"`
	Unit       string `json:"unit"`
	Amount     int64  `json:"amount"`
}

// InvoicePreview exposes the computed lines and their sum without making a payment.
type InvoicePreview struct {
	Period   Period        `json:"period"`
	Lines    []InvoiceLine `json:"lines"`
	Amount   int64         `json:"amount"`
	Currency string        `json:"currency"`
}

type spanKey struct{ price, resource string }
type interval struct{ from, to int64 }

// Preview calculates hourly, daily and counted charges for a period from its stored observations.
func (pricing Pricing) Preview(period Period, spans []Span, uses []Use) (InvoicePreview, error) {
	preview := InvoicePreview{Period: period, Lines: []InvoiceLine{}, Currency: pricing.currency}
	start, end := period.Start.UnixMilli(), period.End.UnixMilli()
	if period.End.Before(period.Start) {
		return preview, errors.New("billing period ends before it starts")
	}
	groups := make(map[spanKey][]interval)
	for _, span := range spans {
		from, to := max(span.StartedAt.UnixMilli(), start), end
		if span.EndedAt != nil {
			to = min(to, span.EndedAt.UnixMilli())
		}
		if from < to {
			key := spanKey{price: span.Price, resource: span.ResourceID}
			groups[key] = append(groups[key], interval{from, to})
		}
	}
	for key, ranges := range groups {
		price, err := pricing.price(key.price)
		if err != nil {
			return preview, err
		}
		line, err := spanInvoiceLine(key, price, ranges)
		if err != nil {
			return preview, err
		}
		if line.Amount > 0 {
			preview.Lines = append(preview.Lines, line)
		}
	}
	useTotals := make(map[string]int64)
	seen := make(map[string]bool)
	for _, use := range uses {
		at := use.At.UnixMilli()
		if at < start || at >= end || seen[use.Key] {
			continue
		}
		price, err := pricing.price(use.Price)
		if err != nil {
			return preview, err
		}
		if price.Per != "use" {
			return preview, fmt.Errorf("billing price %s is not per use", use.Price)
		}
		seen[use.Key] = true
		total, err := addAmount(useTotals[use.Price], int64(use.Quantity))
		if err != nil {
			return preview, err
		}
		useTotals[use.Price] = total
	}
	for key, quantity := range useTotals {
		price := pricing.prices[key]
		amount, err := multiplyAmount(price.Amount, quantity)
		if err != nil {
			return preview, err
		}
		if amount > 0 {
			preview.Lines = append(preview.Lines, InvoiceLine{Price: key, Label: price.Label, Unit: "use", Quantity: quantity, Amount: amount})
		}
	}
	slices.SortFunc(preview.Lines, compareLines)
	if len(preview.Lines) > 0 && pricing.fee.Amount > 0 {
		preview.Lines = append(preview.Lines, InvoiceLine{Price: platformFee, Label: pricing.fee.Label, Unit: "month", Quantity: 1, Amount: pricing.fee.Amount})
	}
	for _, line := range preview.Lines {
		amount, err := addAmount(preview.Amount, line.Amount)
		if err != nil {
			return preview, err
		}
		preview.Amount = amount
	}
	return preview, nil
}

// spanInvoiceLine merges repeated or overlapping intervals before rounding hours or UTC days.
func spanInvoiceLine(key spanKey, price Price, ranges []interval) (InvoiceLine, error) {
	line := InvoiceLine{Price: key.price, ResourceID: key.resource, Label: price.Label}
	switch price.Per {
	case "month":
		line.Unit = "hour"
		millis := min(totalDuration(ranges), MonthHours*hourMillis)
		line.Quantity = (millis + hourMillis - 1) / hourMillis
		// Divide before multiplying so the calculation remains exact over the portable integer range.
		line.Amount = (price.Amount/MonthHours)*line.Quantity + ((price.Amount%MonthHours)*line.Quantity+MonthHours/2)/MonthHours
	case "day":
		line.Unit = "day"
		for index, span := range ranges {
			ranges[index] = interval{dayIndex(span.from), dayIndex(span.to-1) + 1}
		}
		line.Quantity = totalDuration(ranges)
		amount, err := multiplyAmount(price.Amount, line.Quantity)
		if err != nil {
			return line, err
		}
		line.Amount = amount
	default:
		return line, fmt.Errorf("billing price %s is per use", key.price)
	}
	return line, nil
}

// totalDuration measures the union of sorted half-open intervals.
func totalDuration(ranges []interval) int64 {
	slices.SortFunc(ranges, func(a, b interval) int {
		switch {
		case a.from < b.from:
			return -1
		case a.from > b.from:
			return 1
		default:
			return 0
		}
	})
	current := ranges[0]
	var total int64
	for _, next := range ranges[1:] {
		if next.from > current.to {
			total += current.to - current.from
			current = next
		} else {
			current.to = max(current.to, next.to)
		}
	}
	return total + current.to - current.from
}

// dayIndex returns the UTC day containing a millisecond, including dates before 1970.
func dayIndex(millis int64) int64 {
	days := millis / dayMillis
	if millis%dayMillis < 0 {
		days--
	}
	return days
}

// compareLines uses the same UTF-16 code-unit order in every runtime.
func compareLines(a, b InvoiceLine) int {
	if a.Price != b.Price {
		return slices.Compare(utf16.Encode([]rune(a.Price)), utf16.Encode([]rune(b.Price)))
	}
	return slices.Compare(utf16.Encode([]rune(a.ResourceID)), utf16.Encode([]rune(b.ResourceID)))
}

// addAmount rejects totals outside the shared JSON safe-integer range.
func addAmount(a, b int64) (int64, error) {
	if a > maxSafeAmount-b {
		return 0, errors.New("billing total exceeds the portable integer range")
	}
	return a + b, nil
}

// multiplyAmount checks the range before multiplying a nonnegative unit price and quantity.
func multiplyAmount(amount, quantity int64) (int64, error) {
	if quantity != 0 && amount > maxSafeAmount/quantity {
		return 0, errors.New("billing amount exceeds the portable integer range")
	}
	return amount * quantity, nil
}
