package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"maps"

	transport "github.com/coder/websocket"
)

// membership gives each trusted join a stable identity even after it leaves and rejoins.
type membership struct {
	leave func()
}

// Join adds an accepted connection to a group chosen by its controller. The returned
// leave function is idempotent. Disconnect also removes the membership.
// Join and PublishMembers use a separate namespace from browser subscription commands.
func (socket Socket) Join(name string) (leave func(), err error) {
	if socket.conn == nil || !validChannel(name) {
		return nil, errors.New("invalid local WebSocket membership")
	}
	conn := socket.conn
	hub := conn.hub
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.closed || conn.ctx.Err() != nil {
		return nil, errors.New("WebSocket connection is closed")
	}
	if existing := conn.memberships[name]; existing != nil {
		return existing.leave, nil
	}
	member := &membership{}
	member.leave = func() {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		hub.removeMembershipLocked(name, conn, member)
	}
	if conn.memberships == nil {
		conn.memberships = make(map[string]*membership)
	}
	if hub.members[name] == nil {
		hub.members[name] = make(map[*connection]*membership)
	}
	conn.memberships[name] = member
	hub.members[name][conn] = member
	return member.leave, nil
}

// removeMembershipLocked removes this exact membership and preserves any later join of the same group.
func (hub *Hub) removeMembershipLocked(name string, conn *connection, member *membership) {
	if conn.memberships[name] != member {
		return
	}
	delete(conn.memberships, name)
	delete(hub.members[name], conn)
	if len(hub.members[name]) == 0 {
		delete(hub.members, name)
	}
}

// currentMembership checks whether a copied membership is still eligible for delivery.
func (hub *Hub) currentMembership(name string, conn *connection, member *membership) bool {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	return conn.memberships[name] == member
}

// PublishMembers sends an application payload to trusted local members after fresh endpoint and
// identity authorization. The returned count is accepted writes. Applications own persistence.
func (hub *Hub) PublishMembers(ctx context.Context, name string, data any) (int, error) {
	if !validChannel(name) {
		return 0, errors.New("invalid local WebSocket group")
	}
	value := dataFrame{frame: frame{Type: "message"}, Data: data}
	payload, err := json.Marshal(value)
	if err != nil || len(payload) > hub.options.MaxPayloadBytes {
		return 0, errors.New("WebSocket message exceeds its JSON payload limits")
	}
	hub.mu.Lock()
	members := maps.Clone(hub.members[name])
	hub.mu.Unlock()
	return fanOut(members, func(conn *connection, member *membership) bool {
		sent := conn.deliver(ctx, func(ctx context.Context, _ Access) bool {
			return hub.currentMembership(name, conn, member) && conn.writePayload(ctx, payload)
		})
		if !sent && hub.currentMembership(name, conn, member) && ctx.Err() == nil {
			conn.stop(transport.StatusTryAgainLater)
		}
		return sent
	}), nil
}
