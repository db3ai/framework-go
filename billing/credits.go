package billing

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// ErrCreditsExhausted reports that an ordinary hold or spend exceeds available credits.
var ErrCreditsExhausted = errors.New("not enough credits are available")

// ErrCreditKeyScope rejects reusing an operation key in a different wallet or bucket.
var ErrCreditKeyScope = errors.New("credit key belongs to another wallet")

// Wallet identifies the billed owner, optional application wallet and prepaid bucket.
type Wallet struct {
	OwnerID string `json:"ownerId"`
	Wallet  string `json:"wallet,omitempty"`
	Bucket  string `json:"bucket"`
}

// CreditBalance separates live grants, active reservations and debt from already completed work.
type CreditBalance struct {
	Available int64        `json:"available"`
	Monthly   *CreditMonth `json:"monthly,omitempty"`
	Extra     int64        `json:"extra"`
	Held      int64        `json:"held"`
	Owed      int64        `json:"owed"`
}

// CreditGrant grants a fixed amount to a wallet, optionally expiring at a UTC instant.
type CreditGrant struct {
	Key       string
	Source    string
	Credits   uint32
	ExpiresAt *time.Time
}

// CreditSpend spends credits once under a stable receipt key.
type CreditSpend struct {
	Key      string
	Source   string
	Credits  uint32
	Overdraw bool
}

// CreditSettlement records the difference needed to bring a receipt up to its cumulative total.
type CreditSettlement struct {
	Spent   uint32        `json:"spent"`
	Balance CreditBalance `json:"balance"`
}

// CreditHold reserves credits until a work receipt is settled, released or expires.
type CreditHold struct {
	Key     string
	Credits uint32
	Until   time.Time
}

// Credits implements durable prepaid wallets independently of payment collection.
type Credits struct {
	pool            *sql.DB
	pricing         Pricing
	now             func() time.Time
	billingAccounts bool
	packProvider    InvoiceProvider
}

type creditAccountPolicy struct {
	complimentary bool
	standing      AccountStatus
	pastDue       sql.NullInt64
}

// NewCredits uses the host's reviewed credit schema, catalogue and optional trusted clock.
func NewCredits(pool *sql.DB, pricing Pricing, now func() time.Time) (*Credits, error) {
	if pool == nil || pricing.credits == nil {
		return nil, errors.New("credit wallets require a database and parsed billing prices")
	}
	if now == nil {
		now = time.Now
	}
	return &Credits{pool: pool, pricing: pricing, now: now}, nil
}

// WithBillingAccounts returns a service that applies account billing policy in the same database.
// The host must install both CreditMigrations and InvoiceMigrations before using it.
func (credits *Credits) WithBillingAccounts() *Credits {
	configured := *credits
	configured.billingAccounts = true
	return &configured
}

// WithPackPayments enables automatic purchases using the host's explicitly selected invoice provider.
func (credits *Credits) WithPackPayments(provider InvoiceProvider) *Credits {
	configured := credits.WithBillingAccounts()
	configured.packProvider = provider
	return configured
}

// Balance reads currently spendable credits for the supplied wallet.
func (credits *Credits) Balance(ctx context.Context, wallet Wallet) (balance CreditBalance, err error) {
	err = credits.withWallet(ctx, wallet, false, func(tx *sql.Tx, id uint64, now int64, _ creditAccountPolicy) error {
		balance, err = creditBalance(ctx, tx, id, now)
		return err
	})
	return balance, err
}

// CanStart checks account standing and whether the wallet can admit ordinary new work.
func (credits *Credits) CanStart(ctx context.Context, wallet Wallet) (bool, error) {
	// Admission checks the account and any due wallet grant before releasing either lock.
	tx, err := credits.pool.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	allowed, err := credits.CanStartInTransaction(ctx, tx, wallet)
	if err != nil {
		return false, err
	}
	return allowed, tx.Commit()
}

// CanStartInTransaction checks the wallet using the caller's admission transaction.
// The transaction must belong to the same database as the credit service.
func (credits *Credits) CanStartInTransaction(ctx context.Context, tx *sql.Tx, wallet Wallet) (bool, error) {
	if err := credits.validateWallet(wallet); err != nil {
		return false, err
	}
	account, err := credits.lockAccountPolicy(ctx, tx, wallet.OwnerID)
	if err != nil || credits.accountSuspended(account, credits.now()) {
		return false, err
	}
	if account.complimentary {
		return true, nil
	}
	id, now, err := credits.lockWallet(ctx, tx, wallet, false)
	if err != nil || id == 0 {
		return false, err
	}
	balance, err := creditBalance(ctx, tx, id, now)
	return balance.Available > 0 && !credits.accountSuspended(account, time.UnixMilli(now)), err
}

// ForCost converts measured cost in minor currency units using the configured bucket rate.
func (credits *Credits) ForCost(bucket string, minor float64) (uint32, error) {
	return credits.pricing.CreditsForCost(bucket, minor)
}

// Hold places or replaces a reservation. A refused replacement preserves an existing hold.
func (credits *Credits) Hold(ctx context.Context, wallet Wallet, hold CreditHold) (balance CreditBalance, err error) {
	if !validReference(hold.Key) || hold.Credits == 0 || hold.Until.IsZero() {
		return balance, errors.New("credit hold requires a key, positive amount and expiry")
	}
	var refused bool
	err = credits.withWallet(ctx, wallet, true, func(tx *sql.Tx, id uint64, now int64, account creditAccountPolicy) error {
		var spentWallet uint64
		err := tx.QueryRowContext(ctx, "SELECT wallet_id FROM db3_credit_spends WHERE receipt=?", hold.Key).Scan(&spentWallet)
		if err == nil && spentWallet != id {
			return ErrCreditKeyScope
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		current, err := findCreditHold(ctx, tx, id, hold.Key, now)
		if err != nil {
			return err
		}
		balance, err = creditBalance(ctx, tx, id, now)
		if err != nil {
			return err
		}
		if balance.Available+int64(current) < int64(hold.Credits) && !account.complimentary {
			refused = true
			return nil
		}
		// Limit a replacement to its wallet, even if another wallet inserts this key concurrently.
		if _, err = tx.ExecContext(ctx, "DELETE FROM db3_credit_holds WHERE wallet_id=? AND receipt=?", id, hold.Key); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO db3_credit_holds(receipt,wallet_id,credits,until_ms) VALUES (?,?,?,?)",
			hold.Key, id, hold.Credits, hold.Until.Unix()*1000); err != nil {
			return err
		}
		balance, err = creditBalance(ctx, tx, id, now)
		return err
	})
	if err == nil && refused {
		err = ErrCreditsExhausted
		if credits.topUpIfLow(ctx, wallet, "hold:"+hold.Key, balance.Available) {
			err = ErrCreditTopUpStarted
		}
	}
	return balance, err
}

// Release ends a trusted work reservation by its globally unique key.
func (credits *Credits) Release(ctx context.Context, key string) error {
	if !validReference(key) {
		return errors.New("credit release requires a key")
	}
	_, err := credits.pool.ExecContext(ctx, "DELETE FROM db3_credit_holds WHERE receipt=?", key)
	return err
}

// withWallet serializes balances, holds and allocations for one wallet within a single commit.
func (credits *Credits) withWallet(ctx context.Context, wallet Wallet, create bool, action func(*sql.Tx, uint64, int64, creditAccountPolicy) error) error {
	if err := credits.validateWallet(wallet); err != nil {
		return err
	}
	tx, err := credits.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	account, err := credits.lockAccountPolicy(ctx, tx, wallet.OwnerID)
	if err != nil {
		return err
	}
	id, now, err := credits.lockWallet(ctx, tx, wallet, create)
	if err != nil || id == 0 {
		return err
	}
	if err := action(tx, id, now, account); err != nil {
		return err
	}
	return tx.Commit()
}

// validateWallet verifies a trusted owner's wallet and its configured bucket before locking rows.
func (credits *Credits) validateWallet(wallet Wallet) error {
	if !validReference(wallet.OwnerID) || wallet.Wallet != "" && !validReference(wallet.Wallet) {
		return errors.New("credits require a valid owner and wallet")
	}
	if _, exists := credits.pricing.credits[wallet.Bucket]; !exists {
		return fmt.Errorf("credit bucket %q is not in db3/billing.json", wallet.Bucket)
	}
	return nil
}

// lockAccountPolicy reads the account before locking its wallet so holds cannot race admission.
func (credits *Credits) lockAccountPolicy(ctx context.Context, tx *sql.Tx, owner string) (creditAccountPolicy, error) {
	var policy creditAccountPolicy
	if !credits.billingAccounts {
		return policy, nil
	}
	err := tx.QueryRowContext(ctx, `SELECT complimentary,standing,past_due_ms
		FROM db3_billing_invoice_accounts WHERE owner_id=? FOR UPDATE`, owner).
		Scan(&policy.complimentary, &policy.standing, &policy.pastDue)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return policy, err
}

// accountSuspended evaluates a stored hold or the current grace deadline using the wallet clock.
func (credits *Credits) accountSuspended(account creditAccountPolicy, at time.Time) bool {
	status, _ := effectiveStanding(account.standing, account.pastDue, credits.pricing.graceDays, at)
	return status == AccountSuspended
}

// lockWallet serializes accounting for the validated wallet and applies any due monthly grant.
func (credits *Credits) lockWallet(ctx context.Context, tx *sql.Tx, wallet Wallet, create bool) (uint64, int64, error) {
	now := credits.now().UnixMilli()
	id, err := lockCreditWallet(ctx, tx, wallet, create, now)
	return id, now, err
}

// lockCreditWallet serializes one wallet and issues its due allowance inside the caller's transaction.
func lockCreditWallet(ctx context.Context, tx *sql.Tx, wallet Wallet, create bool, now int64) (uint64, error) {
	var id uint64
	if create {
		insert, err := tx.ExecContext(ctx, `INSERT INTO db3_credit_wallets(owner_id,wallet,bucket) VALUES (?,?,?)
			ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id)`, wallet.OwnerID, wallet.Wallet, wallet.Bucket)
		if err != nil {
			return 0, err
		}
		selected, err := insert.LastInsertId()
		if err != nil {
			return 0, err
		}
		id = uint64(selected)
	} else {
		err := tx.QueryRowContext(ctx, "SELECT id FROM db3_credit_wallets WHERE owner_id=? AND wallet=? AND bucket=? FOR UPDATE",
			wallet.OwnerID, wallet.Wallet, wallet.Bucket).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
	}
	if create {
		if _, err := tx.ExecContext(ctx, "DELETE FROM db3_credit_holds WHERE wallet_id=? AND until_ms<=?", id, now); err != nil {
			return 0, err
		}
	}
	if err := topUpAllowance(ctx, tx, id, now); err != nil {
		return 0, err
	}
	return id, nil
}

// creditBalance sees all active lots, holds and outstanding debt through the locked wallet.
func creditBalance(ctx context.Context, tx *sql.Tx, wallet uint64, now int64) (CreditBalance, error) {
	var balance CreditBalance
	err := tx.QueryRowContext(ctx, `SELECT
		COALESCE((SELECT SUM(remaining) FROM db3_credit_grants WHERE wallet_id=? AND (expires_ms IS NULL OR expires_ms>?)),0),
		COALESCE((SELECT SUM(credits) FROM db3_credit_holds WHERE wallet_id=? AND until_ms>?),0),
		COALESCE((SELECT SUM(owed) FROM db3_credit_spends WHERE wallet_id=? AND refunded_ms IS NULL),0)`,
		wallet, now, wallet, now, wallet).Scan(&balance.Extra, &balance.Held, &balance.Owed)
	if err != nil {
		return CreditBalance{}, err
	}
	if balance.Extra > maxSafeAmount || balance.Held > maxSafeAmount || balance.Owed > maxSafeAmount {
		return CreditBalance{}, errors.New("credit balance exceeds the portable integer range")
	}
	balance.Available = balance.Extra - balance.Held - balance.Owed
	if balance.Available < -maxSafeAmount {
		return CreditBalance{}, errors.New("credit balance exceeds the portable integer range")
	}
	monthly, err := creditMonth(ctx, tx, wallet, now)
	if err != nil {
		return CreditBalance{}, err
	}
	if monthly != nil {
		balance.Extra -= int64(monthly.Left)
		balance.Monthly = monthly
	}
	return balance, nil
}

// findCreditHold validates the receipt's wallet and counts only a reservation that is still active.
func findCreditHold(ctx context.Context, tx *sql.Tx, wallet uint64, key string, now int64) (uint32, error) {
	var id uint64
	var amount uint32
	var until int64
	err := tx.QueryRowContext(ctx, "SELECT wallet_id,credits,until_ms FROM db3_credit_holds WHERE receipt=?", key).
		Scan(&id, &amount, &until)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if id != wallet {
		return 0, ErrCreditKeyScope
	}
	if until <= now {
		return 0, nil
	}
	return amount, nil
}
