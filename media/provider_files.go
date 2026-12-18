package media

import (
	"context"
	"encoding/hex"
	"errors"
	"io"
)

// ProviderFile returns an account-specific upload receipt for an authorized file.
// Only an uncached file is opened. Concurrent writes retain the first committed receipt.
func (manager *Manager) ProviderFile(ctx context.Context, library Library, id, account string, upload func(io.Reader) (string, error)) (string, error) {
	if _, err := hex.DecodeString(account); err != nil || len(account) != 16 || upload == nil {
		return "", errors.New("invalid media provider account")
	}
	providerID, err := manager.providerFileID(ctx, library, id, account)
	if err != nil || providerID != "" {
		return providerID, err
	}
	_, bytes, err := manager.Open(ctx, library, id)
	if err != nil {
		return "", err
	}
	defer bytes.Close()
	providerID, err = upload(bytes)
	if err != nil {
		return "", err
	}
	if !validText(providerID, 255) {
		return "", errors.New("invalid media provider receipt")
	}
	_, err = manager.pool.ExecContext(ctx, `INSERT INTO db3_go_media_provider_files (file_id,account,provider_file_id)
		SELECT id,?,? FROM db3_go_media_files WHERE id=? AND library_id=? AND status='ready'
		ON DUPLICATE KEY UPDATE provider_file_id=db3_go_media_provider_files.provider_file_id`, account, providerID, id, library.id)
	if err != nil {
		return "", err
	}
	return manager.providerFileID(ctx, library, id, account)
}

// providerFileID returns an empty receipt only for a still-readable file without a cached upload.
func (manager *Manager) providerFileID(ctx context.Context, library Library, id, account string) (string, error) {
	var providerID string
	err := manager.pool.QueryRowContext(ctx, `SELECT COALESCE(p.provider_file_id,'')
		FROM db3_go_media_files AS f LEFT JOIN db3_go_media_provider_files AS p ON p.file_id=f.id AND p.account=?
		WHERE f.id=? AND f.library_id=? AND f.status='ready'`, account, id, library.id).Scan(&providerID)
	return providerID, err
}
