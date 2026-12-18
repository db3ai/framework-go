package db

import (
	"context"
	"errors"
	"sync"
)

// BackupHandler consumes durable request metadata and returns an application-defined receipt.
type BackupHandler func(context.Context, map[string]any) (any, error)

// ErrBackupNotConfigured reports that the current application has no backup handler.
var ErrBackupNotConfigured = errors.New("database backup has not been configured for this application")

// DatabaseBackup is the application-owned invocation point for database backups.
// Its zero value reports an unconfigured handler. Keep one instance per app.
type DatabaseBackup struct {
	mu      sync.RWMutex
	handler BackupHandler
}

// SetBackupHandler installs or replaces the application's dump and storage policy.
func (service *DatabaseBackup) SetBackupHandler(handler BackupHandler) {
	service.mu.Lock()
	service.handler = handler
	service.mu.Unlock()
}

// Backup forwards one request through the registered policy on the caller's context.
func (service *DatabaseBackup) Backup(ctx context.Context, request map[string]any) (any, error) {
	service.mu.RLock()
	handler := service.handler
	service.mu.RUnlock()
	if handler == nil {
		return nil, ErrBackupNotConfigured
	}
	return handler(ctx, request)
}
