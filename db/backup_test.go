package db

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

// TestDatabaseBackup verifies unconfigured errors and forwards the caller's request, context and result.
func TestDatabaseBackup(t *testing.T) {
	service := &DatabaseBackup{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := map[string]any{"id": "archive", "options": []any{"notes", true}}
	if _, err := service.Backup(ctx, request); !errors.Is(err, ErrBackupNotConfigured) {
		t.Fatalf("unconfigured backup error = %v", err)
	}

	receipt := &struct{ Key string }{Key: "notes.sql"}
	service.SetBackupHandler(func(received context.Context, metadata map[string]any) (any, error) {
		if received != ctx || !reflect.DeepEqual(request, metadata) {
			t.Fatalf("backup forwarded the wrong context or metadata: %v", metadata)
		}
		return receipt, nil
	})
	if result, err := service.Backup(ctx, request); err != nil || result != receipt {
		t.Fatalf("backup result = %v, %v", result, err)
	}

	failure := errors.New("archive unavailable")
	service.SetBackupHandler(func(context.Context, map[string]any) (any, error) {
		return nil, failure
	})
	if _, err := service.Backup(ctx, request); !errors.Is(err, failure) {
		t.Fatalf("handler failure = %v", err)
	}
}
