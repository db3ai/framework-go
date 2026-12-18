package billing

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/db3ai/framework-go/db"
)

// CreditAllowance provides recurring credits by calendar month or an application renewal date.
type CreditAllowance struct {
	Credits uint32
	Anchor  *time.Time
	// Prorated limits the first grant to the portion of its period still remaining.
	Prorated bool
}

// CreditMonth reports the active allowance, its remaining credits and when they expire.
type CreditMonth struct {
	Credits uint32    `json:"credits"`
	Left    uint32    `json:"left"`
	EndsAt  time.Time `json:"endsAt"`
}

// SetAllowance configures future refills. A nil allowance cancels refills and lets issued grants expire normally.
func (credits *Credits) SetAllowance(ctx context.Context, wallet Wallet, allowance *CreditAllowance) error {
	if allowance != nil && allowance.Credits == 0 {
		return errors.New("monthly allowance requires positive credits")
	}
	return credits.withWallet(ctx, wallet, allowance != nil, func(tx *sql.Tx, id uint64, now int64, _ creditAccountPolicy) error {
		return storeAllowance(ctx, tx, id, now, allowance)
	})
}

// storeAllowance updates an already locked wallet and records its due grant before committing.
func storeAllowance(ctx context.Context, tx *sql.Tx, id uint64, now int64, allowance *CreditAllowance) error {
	if allowance == nil {
		_, err := tx.ExecContext(ctx, "DELETE FROM db3_credit_allowances WHERE wallet_id=?", id)
		return err
	}
	var anchor any
	if allowance.Anchor != nil {
		anchor = allowance.Anchor.Unix() * 1000
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO db3_credit_allowances(wallet_id,credits,anchor_ms,started_ms,prorated)
		VALUES (?,?,?,?,?) ON DUPLICATE KEY UPDATE credits=VALUES(credits), anchor_ms=VALUES(anchor_ms), prorated=VALUES(prorated)`,
		id, allowance.Credits, anchor, time.UnixMilli(now).Unix()*1000, allowance.Prorated)
	if err != nil {
		return err
	}
	return topUpAllowance(ctx, tx, id, now)
}

// PauseAllowance keeps the current grant available until its expiry and suspends future refills.
func (credits *Credits) PauseAllowance(ctx context.Context, wallet Wallet) error {
	return credits.withWallet(ctx, wallet, false, func(tx *sql.Tx, id uint64, now int64, _ creditAccountPolicy) error {
		_, err := tx.ExecContext(ctx, "UPDATE db3_credit_allowances SET paused_ms=? WHERE wallet_id=? AND paused_ms IS NULL", now, id)
		return err
	})
}

// ResumeAllowance prorates the first resumed period when that wallet has yet to receive its grant.
func (credits *Credits) ResumeAllowance(ctx context.Context, wallet Wallet) error {
	return credits.withWallet(ctx, wallet, false, func(tx *sql.Tx, id uint64, now int64, _ creditAccountPolicy) error {
		execution, err := tx.ExecContext(ctx, `UPDATE db3_credit_allowances SET paused_ms=NULL, started_ms=?, resumed=TRUE
			WHERE wallet_id=? AND paused_ms IS NOT NULL`, time.UnixMilli(now).Unix()*1000, id)
		if err != nil {
			return err
		}
		changed, err := execution.RowsAffected()
		if err != nil || changed == 0 {
			return err
		}
		return topUpAllowance(ctx, tx, id, now)
	})
}

// topUpAllowance issues one grant per wallet and period as part of the admitted wallet operation.
func topUpAllowance(ctx context.Context, tx *sql.Tx, wallet uint64, now int64) error {
	var amount uint32
	var anchor, paused sql.NullInt64
	var started int64
	var prorated, resumed bool
	err := tx.QueryRowContext(ctx, `SELECT credits,anchor_ms,started_ms,paused_ms,prorated,resumed
		FROM db3_credit_allowances WHERE wallet_id=?`, wallet).Scan(&amount, &anchor, &started, &paused, &prorated, &resumed)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil || paused.Valid {
		return err
	}
	start, end := allowancePeriod(time.UnixMilli(now).UTC(), anchor)
	from := start.UnixMilli()
	to := end.UnixMilli()
	if started > from && (prorated || resumed) {
		if started >= to {
			return nil
		}
		amount = uint32(uint64(amount) * uint64(to-started) / uint64(to-from))
	}
	if amount == 0 {
		return nil
	}
	var grant uint64
	err = tx.QueryRowContext(ctx, "SELECT grant_id FROM db3_credit_allowance_periods WHERE wallet_id=? AND period_start_ms=?",
		wallet, from).Scan(&grant)
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	key, err := db.NewID()
	if err != nil {
		return err
	}
	grant, err = insertCreditGrant(ctx, tx, wallet, CreditGrant{
		Key: "allowance:" + key, Source: "allowance", Credits: amount, ExpiresAt: &end,
	})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO db3_credit_allowance_periods(wallet_id,period_start_ms,grant_id) VALUES (?,?,?)", wallet, from, grant)
	return err
}

// allowancePeriod finds the UTC month containing an instant, clamping a renewal to the target month's last day.
func allowancePeriod(at time.Time, anchor sql.NullInt64) (time.Time, time.Time) {
	if !anchor.Valid {
		start := time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC)
		return start, start.AddDate(0, 1, 0)
	}
	origin := time.UnixMilli(anchor.Int64).UTC()
	offset := (at.Year()-origin.Year())*12 + int(at.Month()-origin.Month())
	start := allowanceMonth(origin, offset)
	if start.After(at) {
		offset--
		start = allowanceMonth(origin, offset)
	}
	return start, allowanceMonth(origin, offset+1)
}

// allowanceMonth preserves the renewal time and clamps the day independently in each month.
func allowanceMonth(anchor time.Time, offset int) time.Time {
	month := anchor.Month() + time.Month(offset)
	last := time.Date(anchor.Year(), month+1, 0, 0, 0, 0, 0, time.UTC)
	return time.Date(anchor.Year(), month, min(anchor.Day(), last.Day()),
		anchor.Hour(), anchor.Minute(), anchor.Second(), anchor.Nanosecond(), time.UTC)
}

// creditMonth reads the earliest unspent allowance, excluding other sources from its monthly balance.
func creditMonth(ctx context.Context, tx *sql.Tx, wallet uint64, now int64) (*CreditMonth, error) {
	var month CreditMonth
	var expires int64
	err := tx.QueryRowContext(ctx, `SELECT g.credits,g.remaining,g.expires_ms FROM db3_credit_grants g
		JOIN db3_credit_allowance_periods p ON p.grant_id=g.id
		WHERE g.wallet_id=? AND g.expires_ms>? AND g.remaining>0 ORDER BY g.expires_ms,g.id LIMIT 1`, wallet, now).
		Scan(&month.Credits, &month.Left, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	month.EndsAt = time.UnixMilli(expires).UTC()
	return &month, nil
}
