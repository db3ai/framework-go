package push

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/db3ai/framework-go/security"
)

// Service owns the application's signing identity, device store and push transport.
type Service struct {
	pool    *sql.DB
	signing signingKey
	subject string
	hosts   []string
	client  http.Client
}

// New binds a configured database and an app-owned security key to the Web Push service.
func New(pool *sql.DB, encryption *security.Encryption, options Options) (*Service, error) {
	if pool == nil || encryption == nil {
		return nil, errors.New("web push requires a database and application key")
	}
	subject := options.Subject
	if subject == "" {
		origin, err := url.Parse(options.AppOrigin)
		if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.Host == "" || origin.User != nil {
			return nil, errors.New("web push requires a contact or an application origin")
		}
		subject = origin.Scheme + "://" + origin.Host
	}
	seed, err := encryption.Derive("push.vapid", 32)
	if err != nil {
		return nil, err
	}
	defer clear(seed)
	signing, err := keyFromSeed(seed)
	if err != nil {
		return nil, err
	}
	hosts := options.Hosts
	if hosts == nil {
		hosts = defaultHosts
	}
	client := options.Client
	if client == nil {
		client = http.DefaultClient
	}
	transport := *client
	transport.CheckRedirect = refuseRedirect
	return &Service{pool: pool, signing: signing, subject: subject, hosts: slices.Clone(hosts), client: transport}, nil
}

// PublicKey returns the browser's base64url applicationServerKey.
func (service *Service) PublicKey() string { return service.signing.public }

// refuseRedirect prevents forwarding device ciphertext or VAPID credentials to another destination.
func refuseRedirect(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }

// Send attempts delivery to up to fifty devices and returns the number that accepted.
func (service *Service) Send(ctx context.Context, user string, message Message, options SendOptions) (int, error) {
	message.Title = limitText(message.Title, 200)
	message.Body = limitText(message.Body, 1000)
	if message.Href == "" {
		message.Href = "/"
	}
	var serialized bytes.Buffer
	encoder := json.NewEncoder(&serialized)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(message); err != nil {
		return 0, err
	}
	payload := bytes.TrimSuffix(serialized.Bytes(), []byte("\n"))
	if len(payload) > maxPayloadBytes {
		return 0, nil
	}
	devices, err := service.targets(ctx, user)
	if err != nil {
		return 0, err
	}
	ttl := 86400
	if options.TTLSeconds != nil {
		ttl = min(2419200, max(0, *options.TTLSeconds))
	}
	urgency := options.Urgency
	if urgency == "" {
		urgency = "normal"
	}
	limit := make(chan struct{}, 8)
	var accepted atomic.Int32
	var group sync.WaitGroup
	for _, target := range devices {
		group.Go(func() {
			select {
			case limit <- struct{}{}:
				defer func() { <-limit }()
			case <-ctx.Done():
				return
			}
			if service.deliver(ctx, user, target, payload, message.Tag, strconv.Itoa(ttl), urgency) {
				accepted.Add(1)
			}
		})
	}
	group.Wait()
	return int(accepted.Load()), ctx.Err()
}

// target is the credential snapshot used for one delivery attempt.
type target struct {
	id       string
	endpoint string
	keys     BrowserKeys
}

// targets copies credentials before releasing the database connection for external work.
func (service *Service) targets(ctx context.Context, user string) ([]target, error) {
	rows, err := service.pool.QueryContext(ctx, `SELECT id,endpoint,p256dh,auth FROM push_subscriptions
		WHERE user_id=? AND BINARY user_id=? ORDER BY id LIMIT 50`, user, user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var devices []target
	for rows.Next() {
		var device target
		if err := rows.Scan(&device.id, &device.endpoint, &device.keys.P256DH, &device.keys.Auth); err != nil {
			return nil, err
		}
		devices = append(devices, device)
	}
	return devices, rows.Err()
}

// deliver applies provider outcomes only to the owner and key pair present when the attempt started.
func (service *Service) deliver(ctx context.Context, user string, target target, payload []byte, tag, ttl, urgency string) bool {
	status, err := service.post(ctx, target, payload, tag, ttl, urgency)
	const matching = " WHERE id=? AND BINARY user_id=? AND BINARY p256dh=? AND BINARY auth=?"
	switch {
	case err != nil:
	case status == http.StatusNotFound || status == http.StatusGone:
		_, err = service.pool.ExecContext(ctx, "DELETE FROM push_subscriptions"+matching,
			target.id, user, target.keys.P256DH, target.keys.Auth)
		if err == nil {
			return false
		}
	case status >= 200 && status < 300:
		_, err = service.pool.ExecContext(ctx, "UPDATE push_subscriptions SET last_used_at=UTC_TIMESTAMP(3)"+matching,
			target.id, user, target.keys.P256DH, target.keys.Auth)
		if err == nil {
			return true
		}
	}
	slog.WarnContext(ctx, "Push delivery failed", "action", "push:delivery-failed", "device", target.id, "status", status)
	return false
}

// post performs one bounded HTTPS request with ciphertext and signed origin claims.
func (service *Service) post(ctx context.Context, device target, payload []byte, tag, ttl, urgency string) (int, error) {
	endpoint, err := service.endpoint(device.endpoint)
	if err != nil {
		return 0, err
	}
	receiver, secret, err := parseKeys(device.keys)
	if err != nil {
		return 0, err
	}
	defer clear(secret)
	body, err := encryptPayload(payload, receiver, secret)
	if err != nil {
		return 0, err
	}
	authorization, err := service.signing.authorization("https://"+endpoint.Host, service.subject, time.Now())
	if err != nil {
		return 0, err
	}
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(deadline, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	request.Header.Set("Authorization", authorization)
	request.Header.Set("Content-Encoding", "aes128gcm")
	request.Header.Set("Content-Type", "application/octet-stream")
	request.Header.Set("TTL", ttl)
	request.Header.Set("Urgency", urgency)
	if tag != "" {
		digest := sha256.Sum256([]byte(tag))
		request.Header.Set("Topic", encode(digest[:])[:32])
	}
	response, err := service.client.Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	return response.StatusCode, nil
}
