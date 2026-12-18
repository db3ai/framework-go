package auth

import (
	"context"
	"testing"
	"time"

	"github.com/db3ai/framework-go/db"
	"github.com/db3ai/framework-go/internal/testdb"
)

// TestIdentityModelOwnsApplicationFields verifies ordinary registration, private projection, and rollback.
func TestIdentityModelOwnsApplicationFields(t *testing.T) {
	ctx := t.Context()
	pool := testdb.Open(t, "identity_model")
	service, err := New(pool, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, "ALTER TABLE db3_go_users ADD COLUMN lifecycle VARCHAR(32) NULL"); err != nil {
		t.Fatal(err)
	}
	if _, err := DefineIdentityModel(IdentityModelOptions{
		Fields: []db.Field{db.Text("forbidden", db.TextOptions{Column: "PASSWORD_HASH"})},
	}); err == nil {
		t.Fatal("an application field could bind the stored password hash")
	}
	model, err := DefineIdentityModel(IdentityModelOptions{
		Fields: []db.Field{db.Text("lifecycle", db.TextOptions{Max: 32}).Hidden()},
		BeforeCreate: func(_ context.Context, user User, record *db.Record) error {
			return record.Set("lifecycle", "created:"+user.Name)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	service, err = service.WithIdentityModel(model)
	if err != nil {
		t.Fatal(err)
	}
	const email = "identity@example.test"
	const password = "Fixture identity password 9!"
	owner, err := service.Register(ctx, "Owner", email, password)
	if err != nil {
		t.Fatal(err)
	}
	record, err := service.IdentityRecord(ctx, owner.User.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stage, _ := record.Value("lifecycle"); stage != "created:Owner" {
		t.Fatalf("registration failed to initialize the model field: %v", stage)
	}
	visible := record.Project()
	if len(visible) != 5 || visible["email"] != email {
		t.Fatalf("unexpected public projection fields: %d", len(visible))
	}
	if _, err := service.Login(ctx, email, password); err != nil {
		t.Fatal(err)
	}

	// A failed session insert must undo the app lifecycle insert and its credential.
	if _, err := pool.ExecContext(ctx, "CREATE TRIGGER refuse_identity_session BEFORE INSERT ON db3_go_sessions FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture refusal'"); err != nil {
		t.Fatal(err)
	}
	const rejected = "rejected-identity@example.test"
	if _, err := service.Register(ctx, "Rejected", rejected, password); err == nil {
		t.Fatal("registration accepted a failed session write")
	}
	if _, found, err := service.FindByEmail(ctx, rejected); err != nil || found {
		t.Fatalf("the declined registration left a saved identity: %v", err)
	}
}
