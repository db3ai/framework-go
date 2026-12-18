package notifications_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/notifications"
	"github.com/db3ai/framework-go/queue"
)

// TestFollowUpRetry verifies the stored claim can retry after a vendor refuses an unread follow-up.
func TestFollowUpRetry(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t, "notify")
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, auth.Migrations(), inapp.Migrations(), queue.Migrations(), notifications.Migrations()); err != nil {
		t.Fatal(err)
	}
	users, err := auth.New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ada, err := users.Register(ctx, "Ada", "ada@example.test", "test password fixture")
	if err != nil {
		t.Fatal(err)
	}
	inbox, err := inapp.New(pool, inapp.Options{})
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	service, err := notifications.New(pool, users, inbox, notifications.Options{
		Drivers: map[string]notifications.Driver{
			"mail": {
				Route: func(_ context.Context, user auth.User) (string, error) { return user.Email, nil },
				// The only double is the external provider boundary.
				Send: func(_ context.Context, to string, message json.RawMessage) (notifications.ProviderResult, error) {
					if to != ada.User.Email || string(message) != `{"text":"Review the report."}` {
						t.Fatalf("misrouted provider request: %q %s", to, message)
					}
					attempts++
					if attempts == 1 {
						return notifications.ProviderResult{}, errors.New("temporary provider refusal")
					}
					return notifications.ProviderResult{ID: "provider-2"}, nil
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	notice := notifications.Notification{
		Type: "report.ready",
		Select: func(_ auth.User) notifications.Content {
			return notifications.Content{
				Key:   "report:1",
				InApp: &inapp.Message{Title: "Report ready", Body: "Review the report."},
				Channels: []notifications.Channel{{Name: "mail", Render: func(_ notifications.InboxContext) (json.RawMessage, error) {
					return json.RawMessage(`{"text":"Review the report."}`), nil
				}}},
			}
		},
	}
	recipients := []string{ada.User.ID, ada.User.ID}
	initial, err := service.Send(ctx, recipients, notice)
	if err != nil || len(initial) != 1 || initial[0].Channels["mail"] != notifications.Held {
		t.Fatalf("notification = %v, %v", initial, err)
	}
	processed, err := service.WorkOne(ctx)
	if !processed || !errors.Is(err, notifications.ErrChannelDelivery) {
		t.Fatalf("first attempt = %v, %v", processed, err)
	}
	assertMail := func(status, reference string) {
		t.Helper()
		history, err := service.History(ctx, ada.User.ID, notice.Type, 10)
		if err != nil || len(history) != 2 {
			t.Fatalf("history = %v, %v", history, err)
		}
		for _, entry := range history {
			if entry.Channel == "mail" {
				if entry.Status != status || entry.Reference != reference {
					t.Fatalf("mail history = %v, want %s %s", entry, status, reference)
				}
				return
			}
		}
		t.Fatal("mail history unavailable")
	}
	assertMail("held", "")
	retried, err := service.Send(ctx, recipients, notice)
	if err != nil || len(retried) != 1 || retried[0].InApp.ID != initial[0].InApp.ID {
		t.Fatalf("retry = %v, %v", retried, err)
	}
	if processed, err := service.WorkOne(ctx); !processed || err != nil {
		t.Fatalf("resubmitted delivery = %v, %v", processed, err)
	}
	assertMail("sent", "provider-2")
	if _, err := service.Send(ctx, recipients, notice); err != nil {
		t.Fatal(err)
	}
	if processed, err := service.WorkOne(ctx); !processed || err != nil || attempts != 2 {
		t.Fatalf("terminal retry = %v, %v, provider attempts %d", processed, err, attempts)
	}
}
