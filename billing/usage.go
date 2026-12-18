package billing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// Usage binds a reviewed billing catalogue to the application's durable metering store.
type Usage struct {
	pool    *sql.DB
	pricing Pricing
}

// usageReader can read a metering snapshot through the pool or an invoice transaction.
type usageReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// NewUsage composes metering after the host installs Migrations.
func NewUsage(pool *sql.DB, pricing Pricing) (*Usage, error) {
	if pool == nil || pricing.prices == nil {
		return nil, errors.New("billing usage requires a database and parsed prices")
	}
	return &Usage{pool: pool, pricing: pricing}, nil
}

// Start begins a resource span, or atomically replaces its active price. A same-price retry keeps its first start.
func (usage *Usage) Start(ctx context.Context, owner, resource, key string, at time.Time) error {
	price, err := usage.pricing.price(key)
	if err != nil {
		return err
	}
	if price.Per != "month" && price.Per != "day" {
		return fmt.Errorf("billing price %s must be per month or day", key)
	}
	return usage.setSpan(ctx, owner, resource, key, at)
}

// Stop closes a running span. Retrying after it has closed leaves the original stop time.
func (usage *Usage) Stop(ctx context.Context, owner, resource string, at time.Time) error {
	return usage.setSpan(ctx, owner, resource, "", at)
}

// setSpan serializes resource transitions for one owner so a resize cannot lose coverage or create two open spans.
func (usage *Usage) setSpan(ctx context.Context, owner, resource, key string, at time.Time) error {
	if !validReference(owner) || !validReference(resource) {
		return errors.New("billing requires a valid owner and resource identity")
	}
	// Closing and opening a span must commit together to retain uninterrupted usage coverage.
	tx, err := usage.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := storeUsageSpan(ctx, tx, owner, resource, key, at); err != nil {
		return err
	}
	return tx.Commit()
}

// storeUsageSpan takes the meter owner lock and changes the resource inside the caller's transaction.
func storeUsageSpan(ctx context.Context, tx *sql.Tx, owner, resource, key string, at time.Time) error {
	recorded := at.Unix() * 1000
	if key != "" {
		if _, err := tx.ExecContext(ctx, "INSERT INTO db3_billing_meter_owners(id) VALUES (?) ON DUPLICATE KEY UPDATE id=id", owner); err != nil {
			return err
		}
	} else {
		var existing string
		err := tx.QueryRowContext(ctx, "SELECT id FROM db3_billing_meter_owners WHERE id=? FOR UPDATE", owner).Scan(&existing)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	var id uint64
	var activePrice string
	err := tx.QueryRowContext(ctx, `SELECT id,price FROM db3_billing_meter_spans
		WHERE owner_id=? AND resource_id=? AND ended_ms IS NULL FOR UPDATE`, owner, resource).Scan(&id, &activePrice)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if activePrice == key {
		return nil
	}
	if id != 0 {
		if _, err = tx.ExecContext(ctx, "UPDATE db3_billing_meter_spans SET ended_ms=? WHERE id=?", recorded, id); err != nil {
			return err
		}
	}
	if key != "" {
		if _, err = tx.ExecContext(ctx, "INSERT INTO db3_billing_meter_spans(owner_id,resource_id,price,started_ms) VALUES (?,?,?,?)",
			owner, resource, key, recorded); err != nil {
			return err
		}
	}
	return nil
}

// Record accepts a counted use under a globally unique application event key. The first committed receipt wins.
func (usage *Usage) Record(ctx context.Context, owner string, observation Use) error {
	if !validReference(owner) || !validReference(observation.Key) {
		return errors.New("billing requires a valid owner and usage key")
	}
	price, err := usage.pricing.price(observation.Price)
	if err != nil {
		return err
	}
	if price.Per != "use" {
		return fmt.Errorf("billing price %s is not per use", observation.Price)
	}
	_, err = usage.pool.ExecContext(ctx, `INSERT INTO db3_billing_meter_uses(receipt_key,owner_id,price,quantity,recorded_ms)
		VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE receipt_key=receipt_key`, observation.Key, owner, observation.Price,
		observation.Quantity, observation.At.Unix()*1000)
	return err
}

// Preview reads all matching intervals and uses in one statement for a consistent snapshot of one owner.
func (usage *Usage) Preview(ctx context.Context, owner string, end time.Time) (InvoicePreview, error) {
	if !validReference(owner) {
		return InvoicePreview{}, errors.New("billing requires a valid owner")
	}
	end = end.UTC()
	year, month, _ := end.Date()
	start := time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
	return usage.previewPeriod(ctx, usage.pool, owner, Period{Start: start, End: end})
}

// previewPeriod reuses the metering calculation when closing a historical period.
func (usage *Usage) previewPeriod(ctx context.Context, reader usageReader, owner string, period Period) (InvoicePreview, error) {
	spans, uses, err := usage.snapshot(ctx, reader, owner, period)
	if err != nil {
		return InvoicePreview{}, err
	}
	return usage.pricing.Preview(period, spans, uses)
}

// snapshot reads matching spans and counted uses for one or more cutoffs within the same period.
func (usage *Usage) snapshot(ctx context.Context, reader usageReader, owner string, period Period) ([]Span, []Use, error) {
	start, end := period.Start.UnixMilli(), period.End.UnixMilli()
	rows, err := reader.QueryContext(ctx, `SELECT resource_id,price,started_ms,ended_ms,NULL
		FROM db3_billing_meter_spans WHERE owner_id=? AND started_ms<? AND (ended_ms IS NULL OR ended_ms>?)
		UNION ALL
		SELECT receipt_key,price,recorded_ms,NULL,quantity FROM db3_billing_meter_uses
		WHERE owner_id=? AND recorded_ms>=? AND recorded_ms<?`, owner, end, start, owner, start, end)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var spans []Span
	var uses []Use
	for rows.Next() {
		var reference, price string
		var started int64
		var ended, quantity sql.NullInt64
		if err := rows.Scan(&reference, &price, &started, &ended, &quantity); err != nil {
			return nil, nil, err
		}
		if quantity.Valid {
			uses = append(uses, Use{Key: reference, Price: price, At: time.UnixMilli(started), Quantity: uint32(quantity.Int64)})
		} else {
			span := Span{ResourceID: reference, Price: price, StartedAt: time.UnixMilli(started)}
			if ended.Valid {
				time := time.UnixMilli(ended.Int64)
				span.EndedAt = &time
			}
			spans = append(spans, span)
		}
	}
	return spans, uses, rows.Err()
}

// validReference bounds trusted domain identifiers to the billing schema's 255 Unicode characters.
func validReference(value string) bool {
	return strings.TrimSpace(value) != "" && utf8.ValidString(value) && utf8.RuneCountInString(value) <= 255
}
