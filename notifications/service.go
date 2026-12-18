package notifications

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/db3ai/framework-go/auth"
	"github.com/db3ai/framework-go/inapp"
	"github.com/db3ai/framework-go/queue"
)

var typeName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,120}$`)
var channelName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,40}$`)

// Service coordinates a migrated inbox, notification history and a SQL-backed follow-up queue.
type Service struct {
	pool    *sql.DB
	users   *auth.Service
	inbox   *inapp.Service
	queue   *queue.Queue
	options Options
	wake    chan struct{}
}

// New composes an explicit driver registry on the same database that owns the inbox and queue.
func New(pool *sql.DB, users *auth.Service, inbox *inapp.Service, options Options) (*Service, error) {
	jobs, err := queue.New(pool)
	if err != nil || users == nil || inbox == nil {
		return nil, ErrInvalid
	}
	if options.Queue == "" {
		options.Queue = "notifications"
	}
	if len(options.Queue) > 80 || strings.IndexFunc(options.Queue, func(ch rune) bool {
		return ch <= ' ' || ch > '~'
	}) >= 0 {
		return nil, ErrInvalid
	}
	options.Channels = slices.Clone(options.Channels)
	options.WithoutContent = slices.Clone(options.WithoutContent)
	options.Drivers = maps.Clone(options.Drivers)
	options.Types = maps.Clone(options.Types)
	for kind, channels := range options.Types {
		options.Types[kind] = slices.Clone(channels)
	}
	for name, driver := range options.Drivers {
		if name == InApp || !channelName.MatchString(name) || driver.Route == nil || driver.Send == nil {
			return nil, ErrInvalid
		}
	}
	return &Service{pool, users, inbox, jobs, options, make(chan struct{}, 1)}, nil
}

// Send resolves the complete audience before rendering, deduplicates recipients and returns the accepted prefix on a later failure.
func (service *Service) Send(ctx context.Context, recipients []string, notification Notification) ([]Delivery, error) {
	if len(recipients) > 100 || !typeName.MatchString(notification.Type) || notification.Select == nil {
		return nil, ErrInvalid
	}
	users := make([]auth.User, 0, len(recipients))
	seen := make(map[string]bool, len(recipients))
	for _, id := range recipients {
		if seen[id] {
			continue
		}
		user, exists, err := service.users.FindUser(ctx, id)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, ErrRecipient
		}
		users = append(users, user)
		seen[user.ID] = true
	}
	deliveries := make([]Delivery, 0, len(users))
	for _, user := range users {
		delivery, err := service.deliver(ctx, user, notification.Type, notification.Select(user))
		deliveries = append(deliveries, delivery)
		if err != nil {
			return deliveries, err
		}
	}
	return deliveries, nil
}

// routedChannel holds eligibility and recipient routing independently of the rendered message.
type routedChannel struct {
	channel Channel
	driver  Driver
	address string
}

// route narrows the requested channels by application policy, address availability and recipient preference.
func (service *Service) route(ctx context.Context, user auth.User, requested []Channel, allowed []string, important bool) ([]routedChannel, error) {
	var routed []routedChannel
	seen := make(map[string]bool, len(requested))
	for _, channel := range requested {
		if seen[channel.Name] || !enabled(allowed, channel.Name) {
			continue
		}
		seen[channel.Name] = true
		driver, present := service.options.Drivers[channel.Name]
		if !present {
			return nil, ErrInvalid
		}
		address, err := driver.Route(ctx, user)
		if err != nil {
			return nil, err
		}
		if address != "" {
			routed = append(routed, routedChannel{channel, driver, address})
		}
	}
	if len(routed) != 0 {
		level, err := service.Level(ctx, user.ID)
		if err != nil {
			return nil, err
		}
		if level == InAppOnly || level == ImportantOnly && !important {
			return nil, nil
		}
	}
	return routed, nil
}

// enabled checks the application policy for a specific channel.
func enabled(channels []string, name string) bool {
	return channels == nil || slices.Contains(channels, name)
}

// deliver persists the inbox first, then queues eligible channels or submits direct sends.
func (service *Service) deliver(ctx context.Context, user auth.User, kind string, content Content) (Delivery, error) {
	result := Delivery{UserID: user.ID, Channels: make(map[string]any)}
	channels, configured := service.options.Types[kind]
	if !configured {
		channels = service.options.Channels
	}
	routed, err := service.route(ctx, user, content.Channels, channels, content.Important)
	if err != nil {
		return result, err
	}
	if len(utf16.Encode([]rune(content.Key))) > 255 {
		return result, ErrInvalid
	}
	var inboxContext InboxContext
	if content.InApp != nil && enabled(channels, InApp) {
		scope := content.Scope
		if scope == (inapp.Scope{}) {
			scope = inapp.Account()
		}
		receipts, err := service.inbox.Send(ctx, []string{user.ID}, *content.InApp, inapp.SendOptions{
			Scope: scope, Type: kind, Key: content.Key, Subject: content.Subject,
		})
		if err != nil {
			return result, err
		}
		result.InApp = &receipts[0]
		inboxContext = InboxContext{ID: result.InApp.ID, Subject: content.Subject}
		message, err := json.Marshal(content.InApp)
		if err != nil {
			return result, err
		}
		entry := Record{
			UserID: user.ID, Type: kind, Key: content.Key, Channel: InApp, Address: user.ID,
			Status: "sent", InAppID: inboxContext.ID, Reference: inboxContext.ID,
			Content: service.stored(kind, Driver{}, message),
		}
		if _, err := recordDelivery(ctx, service.pool, entry); err != nil {
			return result, err
		}
	}
	for _, route := range routed {
		if route.channel.Render == nil || len(utf16.Encode([]rune(route.address))) > 320 {
			return result, ErrInvalid
		}
		message, err := route.channel.Render(inboxContext)
		if err != nil {
			return result, err
		}
		if len(message) > 240<<10 || !json.Valid(message) {
			return result, ErrInvalid
		}
		entry := Record{
			UserID: user.ID, Type: kind, Key: content.Key, Channel: route.channel.Name, Address: route.address,
			InAppID: inboxContext.ID, Content: service.stored(kind, route.driver, message),
		}
		if len(entry.Content) != 0 && !json.Valid(entry.Content) {
			return result, ErrInvalid
		}
		if inboxContext.ID != "" {
			if err := service.hold(ctx, entry, message, max(0, route.channel.Hold.Truncate(time.Second))); err != nil {
				return result, err
			}
			result.Channels[entry.Channel] = Held
			continue
		}
		_, outcome, err := service.sendImmediate(ctx, entry, route.driver, message)
		if err != nil {
			return result, err
		}
		result.Channels[entry.Channel] = outcome
	}
	return result, nil
}

// stored applies the type's retention policy and the channel's history projection.
func (service *Service) stored(kind string, driver Driver, content json.RawMessage) json.RawMessage {
	if slices.Contains(service.options.WithoutContent, kind) {
		return nil
	}
	if driver.Store != nil {
		return driver.Store(slices.Clone(content))
	}
	return content
}

// Level reads the configured preference and defaults to all channels for a new account.
func (service *Service) Level(ctx context.Context, userID string) (Level, error) {
	var level Level
	err := service.pool.QueryRowContext(ctx, "SELECT level FROM "+preferenceTable+" WHERE user_id=?", userID).Scan(&level)
	if errors.Is(err, sql.ErrNoRows) {
		return Everything, nil
	}
	return level, err
}

// SetLevel writes a trusted account's preference in one upsert.
func (service *Service) SetLevel(ctx context.Context, userID string, level Level) (Level, error) {
	if level != Everything && level != ImportantOnly && level != InAppOnly {
		return "", ErrInvalid
	}
	if _, exists, err := service.users.FindUser(ctx, userID); err != nil {
		return "", err
	} else if !exists {
		return "", ErrRecipient
	}
	_, err := service.pool.ExecContext(ctx, "INSERT INTO "+preferenceTable+` (user_id,level,updated_at) VALUES (?,?,UTC_TIMESTAMP(3))
		ON DUPLICATE KEY UPDATE level=VALUES(level),updated_at=VALUES(updated_at)`, userID, level)
	return level, err
}
