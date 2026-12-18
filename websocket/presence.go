package websocket

import (
	"context"
	"slices"
	"strings"
)

// Presence counts the ready, authenticated connections for one user on an exact endpoint.
type Presence struct {
	UserID      string `json:"userId"`
	Connections int    `json:"connections"`
}

// Presence lists authenticated users in this process on path, excluding query parameters.
// Applications own authorization for disclosure. Network loss may take a heartbeat to detect.
func (hub *Hub) Presence(path string) []Presence {
	counts := make(map[string]int)
	hub.mu.Lock()
	for conn := range hub.connections {
		if conn.path == path && conn.presenceUser != "" && !conn.closing.Load() {
			counts[conn.presenceUser]++
		}
	}
	hub.mu.Unlock()
	users := make([]Presence, 0, len(counts))
	for userID, connections := range counts {
		users = append(users, Presence{UserID: userID, Connections: connections})
	}
	slices.SortFunc(users, func(a, b Presence) int { return strings.Compare(a.UserID, b.UserID) })
	return users
}

// OnPresence subscribes to changes on one exact local endpoint until ctx is canceled or the hub closes.
// Signals are coalesced. Subscribe before reading the initial snapshot and read Presence on each signal.
func (hub *Hub) OnPresence(ctx context.Context, path string) <-chan struct{} {
	updates := make(chan struct{}, 1)
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.closed || ctx.Err() != nil {
		close(updates)
		return updates
	}
	if hub.presence[path] == nil {
		hub.presence[path] = make(map[chan struct{}]func() bool)
	}
	hub.presence[path][updates] = context.AfterFunc(ctx, func() {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		if _, active := hub.presence[path][updates]; active {
			delete(hub.presence[path], updates)
			close(updates)
			if len(hub.presence[path]) == 0 {
				delete(hub.presence, path)
			}
		}
	})
	return updates
}

// addPresence records a ready session and signals again as soon as its lifetime ends.
func (hub *Hub) addPresence(conn *connection, userID string) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.closed || conn.ctx.Err() != nil {
		return
	}
	conn.presenceUser = userID
	hub.signalPresenceLocked(conn.path)
	context.AfterFunc(conn.ctx, func() {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		conn.presenceUser = ""
		hub.signalPresenceLocked(conn.path)
	})
}

// signalPresenceLocked wakes watchers without blocking a connection on application work.
func (hub *Hub) signalPresenceLocked(path string) {
	for updates := range hub.presence[path] {
		select {
		case updates <- struct{}{}:
		default:
		}
	}
}

// closePresenceLocked detaches cancellation callbacks and closes each remaining watcher once.
func (hub *Hub) closePresenceLocked() {
	for _, listeners := range hub.presence {
		for updates, stop := range listeners {
			stop()
			close(updates)
		}
	}
	clear(hub.presence)
}
