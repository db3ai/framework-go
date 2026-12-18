package inapp_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestAtomicAcceptance verifies durable batch isolation inside a caller-owned transaction.
func TestAtomicAcceptance(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t, "in_app")
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, auth.Migrations(), inapp.Migrations()); err != nil {
		t.Fatal(err)
	}
	identity, err := auth.New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ada, err := identity.Register(ctx, "Ada", "ada@example.test", "fixture password one")
	if err != nil {
		t.Fatal(err)
	}
	grace, err := identity.Register(ctx, "Grace", "grace@example.test", "fixture password two")
	if err != nil {
		t.Fatal(err)
	}
	var changes []string
	inbox, err := inapp.New(pool, inapp.Options{
		// Capture invalidations through the actual post-commit callback.
		OnChanged: func(_ context.Context, id string) error {
			changes = append(changes, id)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	options := inapp.SendOptions{Scope: inapp.Account(), Type: "report.ready", Key: "report:1", Subject: "report:1"}
	message := inapp.Message{Title: "Report ready", Body: "Your report is ready."}
	original, err := inbox.Send(ctx, []string{grace.User.ID}, message, options)
	if err != nil || len(original) != 1 {
		t.Fatalf("initial acceptance = %v, %v", original, err)
	}

	outer, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer outer.Rollback()
	changed := inapp.Message{Title: "A different report", Body: message.Body}
	recipients := []string{ada.User.ID, grace.User.ID, ada.User.ID}
	if _, err := inbox.SendInTransaction(ctx, outer, recipients, changed, options); !errors.Is(err, inapp.ErrConflict) {
		t.Fatalf("changed content returned %v, want ErrConflict", err)
	}
	if err := outer.Commit(); err != nil {
		t.Fatal(err)
	}
	page, err := inbox.Inbox(ctx, ada.User.ID, inapp.InboxQuery{Scope: inapp.Account()})
	if err != nil || len(page.Items) != 0 {
		t.Fatalf("committing the outer transaction left a partial batch: %v, %v", page, err)
	}

	outer, err = pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer outer.Rollback()
	pending, err := inbox.SendInTransaction(ctx, outer, recipients, message, options)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(changes, []string{grace.User.ID}) {
		t.Fatalf("invalidation before commit: %v", changes)
	}
	if err := outer.Commit(); err != nil {
		t.Fatal(err)
	}
	receipts := inbox.PublishCommitted(ctx, pending)
	if len(receipts) != 2 || receipts[0].UserID != ada.User.ID || receipts[0].Status != "created" ||
		receipts[1].ID != original[0].ID || receipts[1].Status != "existing" {
		t.Fatalf("wrong acceptance for mixed retry: %v", receipts)
	}
	inbox.PublishCommitted(ctx, pending)
	if !reflect.DeepEqual(changes, []string{grace.User.ID, ada.User.ID}) {
		t.Fatalf("wrong recipients invalidated: %v", changes)
	}
	unread, err := inbox.IsUnread(ctx, receipts[0].ID)
	if err != nil || !unread {
		t.Fatalf("fresh receipt unread = %v, %v", unread, err)
	}
	count, err := inbox.ReadSubject(ctx, ada.User.ID, inapp.Account(), options.Subject)
	if err != nil || count != 1 {
		t.Fatalf("read subject changed %d rows, %v", count, err)
	}
	unread, err = inbox.IsUnread(ctx, receipts[0].ID)
	if err != nil || unread {
		t.Fatalf("receipt unread after marking subject = %v, %v", unread, err)
	}
}
