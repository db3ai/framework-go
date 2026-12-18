package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	transport "github.com/coder/websocket"
)

const maxChannelLength = 256
const maxSubscriptions = 128

var channelName = regexp.MustCompile(`^[A-Za-z0-9_.-]+(:[A-Za-z0-9_.-]+)*$`)
var channelParameter = regexp.MustCompile(`^\{[A-Za-z][A-Za-z0-9_]*\}$`)

// ChannelAccess adds the requested resource and its whole-segment parameters to fresh access.
type ChannelAccess struct {
	Access
	Channel string
	Params  map[string]string
}

// Channel defines an application-owned private subscription policy.
type Channel struct {
	segments  []string
	authorize func(context.Context, ChannelAccess) bool
}

// DefineChannel validates a pattern such as note:{id} and installs its access policy.
func DefineChannel(pattern string, authorize func(context.Context, ChannelAccess) bool) (Channel, error) {
	if pattern == "" || len(pattern) > maxChannelLength || authorize == nil {
		return Channel{}, errors.New("invalid WebSocket channel definition")
	}
	segments := strings.Split(pattern, ":")
	parameters := make(map[string]bool)
	for _, segment := range segments {
		if channelParameter.MatchString(segment) {
			if parameters[segment] {
				return Channel{}, errors.New("duplicate WebSocket channel parameter")
			}
			parameters[segment] = true
		} else if !validChannel(segment) {
			return Channel{}, errors.New("invalid WebSocket channel segment")
		}
	}
	return Channel{segments: segments, authorize: authorize}, nil
}

type subscription struct {
	channel Channel
	params  map[string]string
}

// allows presents a fresh parameter map so callbacks cannot mutate stored policy inputs.
func (member *subscription) allows(ctx context.Context, access Access, name string) bool {
	params := make(map[string]string, len(member.params))
	for key, value := range member.params {
		params[key] = value
	}
	return access.UserID != "" && member.channel.authorize(ctx, ChannelAccess{Access: access, Channel: name, Params: params})
}

// validChannel accepts only the ASCII segment format used by the browser protocol.
func validChannel(name string) bool {
	return len(name) <= maxChannelLength && channelName.MatchString(name)
}

// resolveChannel rejects unknown or ambiguous channel matches.
func resolveChannel(channels []Channel, name string) *subscription {
	parts := strings.Split(name, ":")
	var resolved *subscription
	for _, channel := range channels {
		if params := channel.match(parts); params != nil {
			if resolved != nil {
				return nil
			}
			resolved = &subscription{channel: channel, params: params}
		}
	}
	return resolved
}

// match extracts parameter values while requiring every static segment to match.
func (channel Channel) match(parts []string) map[string]string {
	if len(channel.segments) != len(parts) {
		return nil
	}
	params := make(map[string]string)
	for index, segment := range channel.segments {
		if segment[0] == '{' {
			params[segment[1:len(segment)-1]] = parts[index]
		} else if segment != parts[index] {
			return nil
		}
	}
	return params
}

// channelAction processes the reserved protocol without exposing it to an app controller.
func (connection *connection) channelAction(ctx context.Context, data json.RawMessage) bool {
	var command struct {
		Type    string          `json:"type"`
		Channel json.RawMessage `json:"channel"`
	}
	if json.Unmarshal(data, &command) != nil ||
		(command.Type != "channel.subscribe" && command.Type != "channel.unsubscribe") {
		return false
	}
	var name string
	if json.Unmarshal(command.Channel, &name) != nil || !validChannel(name) {
		connection.stop(transport.StatusPolicyViolation)
		return true
	}
	if !connection.lock(ctx) {
		connection.stop(transport.StatusTryAgainLater)
		return true
	}
	defer connection.unlock()
	access, valid := connection.authorize(ctx)
	if !valid {
		return true
	}
	if command.Type == "channel.unsubscribe" {
		connection.hub.leave(name, connection)
		return true
	}
	candidate := resolveChannel(connection.endpoint.Channels, name)
	if candidate == nil || !candidate.allows(ctx, access, name) || !connection.hub.join(name, connection, candidate) {
		connection.hub.leave(name, connection)
		connection.write(ctx, channelMessage("channel.denied", name))
		return true
	}
	connection.write(ctx, channelMessage("channel.subscribed", name))
	return true
}

// channelMessage wraps subscription control data in the public server message envelope.
func channelMessage(kind, name string) dataFrame {
	return dataFrame{frame: frame{Type: "message"}, Data: frame{Type: kind, Channel: name}}
}

// join inserts at most one member per connection and keeps both indexes consistent.
func (hub *Hub) join(name string, conn *connection, member *subscription) bool {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.closed || conn.ctx.Err() != nil {
		return false
	}
	if conn.subscriptions[name] != nil {
		return true
	}
	if len(conn.subscriptions) >= maxSubscriptions {
		return false
	}
	if hub.channels[name] == nil {
		hub.channels[name] = make(map[*connection]*subscription)
	}
	hub.channels[name][conn] = member
	conn.subscriptions[name] = member
	return true
}

// leave removes an active membership after an unsubscribe or an access change.
func (hub *Hub) leave(name string, conn *connection) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	hub.leaveLocked(name, conn, conn.subscriptions[name])
}

// leaveLocked clears matching indexes without removing an unrelated subscription.
func (hub *Hub) leaveLocked(name string, conn *connection, member *subscription) {
	if member == nil || conn.subscriptions[name] != member {
		return
	}
	delete(conn.subscriptions, name)
	delete(hub.channels[name], conn)
	if len(hub.channels[name]) == 0 {
		delete(hub.channels, name)
	}
}

// current checks that a copied membership has not been removed or replaced.
func (hub *Hub) current(name string, conn *connection, member *subscription) bool {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	return conn.subscriptions[name] == member
}

// Publish sends a named event to currently authorized local subscribers.
// The count represents accepted socket writes. Persistence and replay belong to the application.
func (hub *Hub) Publish(ctx context.Context, name, event string, data any) (int, error) {
	if !validChannel(name) || event == "" || len(event) > maxChannelLength {
		return 0, errors.New("invalid WebSocket event")
	}
	notification := dataFrame{frame: frame{Type: "channel.event", Channel: name, Event: event}, Data: data}
	value := dataFrame{frame: frame{Type: "message"}, Data: notification}
	payload, err := json.Marshal(value)
	if err != nil || len(payload) > hub.options.MaxPayloadBytes {
		return 0, errors.New("WebSocket event exceeds its JSON payload limits")
	}
	hub.mu.Lock()
	members := maps.Clone(hub.channels[name])
	hub.mu.Unlock()

	return fanOut(members, func(conn *connection, member *subscription) bool {
		sent := conn.deliver(ctx, func(ctx context.Context, access Access) bool {
			if !hub.current(name, conn, member) {
				return false
			}
			if !member.allows(ctx, access, name) {
				hub.leave(name, conn)
				if !conn.write(ctx, channelMessage("channel.denied", name)) {
					conn.stop(transport.StatusPolicyViolation)
				}
				return false
			}
			return conn.writePayload(ctx, payload)
		})
		if !sent && hub.current(name, conn, member) && ctx.Err() == nil {
			// A stalled live connection must reconnect and reload authoritative state.
			conn.stop(transport.StatusTryAgainLater)
		}
		return sent
	}), nil
}

// fanOut lets each connection enforce its own delivery budget and counts accepted writes.
func fanOut[T any](members map[*connection]T, send func(*connection, T) bool) int {
	var delivered atomic.Int32
	var jobs sync.WaitGroup
	for conn, member := range members {
		jobs.Go(func() {
			if send(conn, member) {
				delivered.Add(1)
			}
		})
	}
	jobs.Wait()
	return int(delivered.Load())
}
