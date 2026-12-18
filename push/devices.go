package push

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/db"
)

// Subscribe validates and saves a device, transferring the same endpoint to a new owner atomically.
func (service *Service) Subscribe(ctx context.Context, user string, input Subscription, label string) (Device, error) {
	target, err := service.endpoint(input.Endpoint)
	if err != nil || user == "" || len(utf16.Encode([]rune(user))) > 255 {
		return Device{}, ErrInvalid
	}
	receiver, secret, err := parseKeys(input.Keys)
	if err != nil {
		return Device{}, err
	}
	defer clear(secret)
	id, err := db.NewID()
	if err != nil {
		return Device{}, err
	}
	label = limitText(strings.TrimSpace(label), 120)
	endpoint := target.String()
	hash := endpointHash(endpoint)
	_, err = service.pool.ExecContext(ctx, `INSERT INTO push_subscriptions
		(id,user_id,endpoint,endpoint_hash,p256dh,auth,label,created_at)
		VALUES (?,?,?,?,?,?,NULLIF(?,''),UTC_TIMESTAMP(3))
		ON DUPLICATE KEY UPDATE user_id=VALUES(user_id),endpoint=VALUES(endpoint),
			p256dh=VALUES(p256dh),auth=VALUES(auth),label=VALUES(label)`,
		id, user, endpoint, hash, encode(receiver.Bytes()), encode(secret), label)
	if err != nil {
		return Device{}, err
	}
	return scanDevice(service.pool.QueryRowContext(ctx, `SELECT id,label,created_at,last_used_at
		FROM push_subscriptions WHERE endpoint_hash=? AND BINARY user_id=?`, hash, user))
}

// Unsubscribe deletes a single authenticated owner's endpoint.
func (service *Service) Unsubscribe(ctx context.Context, user, value string) (bool, error) {
	result, err := service.pool.ExecContext(ctx, `DELETE FROM push_subscriptions
		WHERE endpoint_hash=? AND BINARY user_id=?`, endpointHash(value), user)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count > 0, err
}

// HasDevices reports whether the account is reachable through its saved subscriptions.
func (service *Service) HasDevices(ctx context.Context, user string) (bool, error) {
	var exists bool
	err := service.pool.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM push_subscriptions WHERE user_id=? AND BINARY user_id=?
	)`, user, user).Scan(&exists)
	return exists, err
}

// Devices lists a bounded number of safe account-owned device projections, newest first.
func (service *Service) Devices(ctx context.Context, user string) ([]Device, error) {
	rows, err := service.pool.QueryContext(ctx, `SELECT id,label,created_at,last_used_at
		FROM push_subscriptions WHERE user_id=? AND BINARY user_id=?
		ORDER BY created_at DESC,id DESC LIMIT 50`, user, user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	devices := make([]Device, 0)
	for rows.Next() {
		device, err := scanDevice(rows)
		if err != nil {
			return nil, err
		}
		devices = append(devices, device)
	}
	return devices, rows.Err()
}

// endpointHash uses the same portable index value as TypeScript and Rust.
func endpointHash(endpoint string) string {
	digest := sha256.Sum256([]byte(endpoint))
	return hex.EncodeToString(digest[:])
}

// scanDevice projects timestamp and label columns without reading delivery secrets.
func scanDevice(row interface{ Scan(...any) error }) (Device, error) {
	var device Device
	var created time.Time
	var used sql.NullTime
	if err := row.Scan(&device.ID, &device.Label, &created, &used); err != nil {
		return Device{}, err
	}
	const isoMillis = "2006-01-02T15:04:05.000Z"
	device.CreatedAt = created.UTC().Format(isoMillis)
	if used.Valid {
		usedAt := used.Time.UTC().Format(isoMillis)
		device.LastUsedAt = &usedAt
	}
	return device, nil
}
