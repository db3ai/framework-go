package websocket

import _ "embed"

//go:embed client.mjs
var browserClientSource string

// BrowserClientSource returns the portable WebSocket client as a standalone ES module.
func BrowserClientSource() string {
	return browserClientSource
}
