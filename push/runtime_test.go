package push

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/db3ai/framework-go/db/migrations"
	"github.com/db3ai/framework-go/internal/testdb"
	"github.com/db3ai/framework-go/security"
)

// TestWebPushDevices uses real MariaDB state and sends only to the isolated synthetic provider.
func TestWebPushDevices(t *testing.T) {
	address := os.Getenv("DB3_PUSH_TEST_ADDRESS")
	if address == "" {
		t.Skip("run the shared Web Push provider fixture")
	}
	fixture := loadContract(t)
	ctx := t.Context()
	pool := testdb.Open(t, "push")
	if _, err := migrations.Apply(ctx, pool, migrations.Policy{}, Migrations()); err != nil {
		t.Fatal(err)
	}
	encryption, err := security.EncryptionFromKey(fixture.ApplicationKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := os.ReadFile(os.Getenv("DB3_PUSH_TEST_CA_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	trusted := x509.NewCertPool()
	if !trusted.AppendCertsFromPEM(cert) {
		t.Fatal("invalid test CA")
	}
	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: trusted, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, endpoint string) (net.Conn, error) {
			if endpoint != fixture.ProviderHost+":443" {
				return nil, errors.New("unexpected fixture destination")
			}
			return (&net.Dialer{}).DialContext(ctx, network, address)
		},
	}}
	options := Options{AppOrigin: fixture.Subject, Hosts: []string{fixture.ProviderHost}, Client: client}
	service, err := New(pool, encryption, options)
	if err != nil {
		t.Fatal(err)
	}
	base := "https://" + fixture.ProviderHost + "/go/"
	subscription := Subscription{Keys: BrowserKeys{P256DH: fixture.ReceiverPublic, Auth: fixture.Auth}}
	for _, rejected := range []string{"http://" + fixture.ProviderHost, "https://user@" + fixture.ProviderHost,
		"https://" + fixture.ProviderHost + ":9222", "https://" + fixture.ProviderHost + ".example.org"} {
		subscription.Endpoint = rejected
		if _, err := service.Subscribe(ctx, "owner", subscription, ""); !errors.Is(err, ErrInvalid) {
			t.Fatalf("accepted endpoint %q: %v", rejected, err)
		}
	}
	subscription.Endpoint = base + "accepted"
	added, err := service.Subscribe(ctx, "owner", subscription, " Browser ")
	if err != nil || added.Label == nil || *added.Label != "Browser" || added.LastUsedAt != nil {
		t.Fatalf("saved device = %+v, %v", added, err)
	}
	if removed, err := service.Unsubscribe(ctx, "OWNER", subscription.Endpoint); err != nil || removed {
		t.Fatalf("another owner removed device: %v %v", removed, err)
	}
	moved, err := service.Subscribe(ctx, "other", subscription, "")
	if err != nil || moved.ID != added.ID {
		t.Fatalf("transferred device = %+v, %v", moved, err)
	}
	if reachable, err := service.HasDevices(ctx, "owner"); err != nil || reachable {
		t.Fatalf("old owner keeps device: %v %v", reachable, err)
	}
	for _, path := range []string{"gone", "redirect"} {
		subscription.Endpoint = base + path
		if _, err := service.Subscribe(ctx, "other", subscription, path); err != nil {
			t.Fatal(err)
		}
	}
	replacement, err := New(pool, encryption, options)
	if err != nil || replacement.PublicKey() != fixture.PublicKey {
		t.Fatalf("restarted Web Push service: %v", err)
	}
	sent, err := replacement.Send(ctx, "other", fixture.Message, SendOptions{TTLSeconds: &fixture.TTL, Urgency: fixture.Urgency})
	if err != nil || sent != 1 {
		t.Fatalf("provider acceptance count = %d, %v", sent, err)
	}
	devices, err := replacement.Devices(ctx, "other")
	if err != nil || len(devices) != 2 {
		t.Fatalf("surviving devices = %+v, %v", devices, err)
	}
	for _, device := range devices {
		if (device.ID == added.ID) != (device.LastUsedAt != nil) {
			t.Fatalf("incorrect delivery receipt: %+v", device)
		}
	}
	projection, err := json.Marshal(devices)
	if err != nil || strings.Contains(string(projection), fixture.Auth) || strings.Contains(string(projection), fixture.ProviderHost) {
		t.Fatal("public device projection included a subscription credential")
	}
}
