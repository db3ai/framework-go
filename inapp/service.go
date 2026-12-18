package inapp

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Service owns inbox persistence and explicit application policy over one database.
type Service struct {
	pool    *sql.DB
	options Options
}

// New binds the inbox to the host's migrated database without creating tables.
func New(pool *sql.DB, options Options) (*Service, error) {
	if pool == nil {
		return nil, errors.New("an inbox database is required")
	}
	if options.ResolveRecipient == nil {
		options.ResolveRecipient = resolveRecipient
	}
	return &Service{pool: pool, options: options}, nil
}

// resolveRecipient takes a current lock on the canonical auth identity before acceptance.
func resolveRecipient(ctx context.Context, tx *sql.Tx, id string) (string, error) {
	var canonical string
	err := tx.QueryRowContext(ctx, "SELECT id FROM db3_go_users WHERE id=? FOR UPDATE", id).Scan(&canonical)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return canonical, err
}

// reader checks authorization for an identity already resolved by the host's authentication boundary.
func (service *Service) reader(ctx context.Context, userID string, scope Scope, operation string) error {
	if !validScope(scope) {
		return ErrInvalid
	}
	if userID == "" {
		return ErrUnauthenticated
	}
	return service.authorize(ctx, userID, scope, operation)
}

// authorize checks explicit app policy on both account and named scopes when configured.
func (service *Service) authorize(ctx context.Context, userID string, scope Scope, operation string) error {
	if service.options.AuthorizeScope == nil {
		if scope.Type == "account" {
			return nil
		}
		return ErrForbidden
	}
	allowed, err := service.options.AuthorizeScope(ctx, userID, scope, operation)
	if err != nil {
		return err
	}
	if !allowed {
		return ErrForbidden
	}
	return nil
}

// changed signals committed inbox work and keeps delivery failures out of persistence results.
func (service *Service) changed(ctx context.Context, userID string) {
	if service.options.OnChanged == nil {
		return
	}
	delivery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	defer func() {
		if recover() != nil {
			service.deliveryError(errors.New("inbox invalidation panicked"))
		}
	}()
	if err := service.options.OnChanged(delivery, userID); err != nil {
		service.deliveryError(err)
	}
}

// deliveryError reports a hook failure without allowing the reporter to undo committed acceptance.
func (service *Service) deliveryError(err error) {
	defer func() { _ = recover() }()
	if service.options.OnDeliveryError != nil {
		service.options.OnDeliveryError(err)
	}
}
