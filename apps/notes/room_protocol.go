package notes

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf16"
)

// roomPoint describes a normalized drawing or cursor position independent of screen size.
type roomPoint struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

// roomStroke is one immutable, server-attributed drawing gesture.
type roomStroke struct {
	ID     string      `json:"id"`
	Author string      `json:"author"`
	Color  string      `json:"color"`
	Points []roomPoint `json:"points"`
}

// roomChat is one committed and server-attributed chat message.
type roomChat struct {
	ID     string `json:"id"`
	Author string `json:"author"`
	Text   string `json:"text"`
	At     string `json:"at"`
}

// roomParticipant represents one live tab and keeps account identity independent of its profile.
type roomParticipant struct {
	ID     string     `json:"id"`
	UserID *string    `json:"userId"`
	Name   string     `json:"name"`
	Color  string     `json:"color"`
	Cursor *roomPoint `json:"cursor"`
}

// roomCommand contains only the fields admitted by the selected command.
type roomCommand struct {
	kind, name, color, text string
	point                   *roomPoint
	points                  []roomPoint
}

var roomColor = regexp.MustCompile(`^#[a-fA-F0-9]{6}$`)

// roomString accepts just a JSON string and reports missing and null fields as invalid.
func roomString(raw json.RawMessage) (string, bool) {
	var value *string
	if json.Unmarshal(raw, &value) != nil || value == nil {
		return "", false
	}
	return *value, true
}

// parseRoomPoint rejects extra, missing, null and out-of-range coordinates.
func parseRoomPoint(raw json.RawMessage) (*roomPoint, bool) {
	var fields map[string]*float64
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 2 {
		return nil, false
	}
	x, y := fields["x"], fields["y"]
	if x == nil || y == nil || *x < 0 || *x > 1 || *y < 0 || *y > 1 {
		return nil, false
	}
	return &roomPoint{X: *x, Y: *y}, true
}

// trimRoomText counts UTF-16 units to match the existing Notes command bounds.
func trimRoomText(raw json.RawMessage, limit int) (string, bool) {
	value, ok := roomString(raw)
	value = strings.TrimFunc(value, roomWhitespace)
	return value, ok && value != "" && len(utf16.Encode([]rune(value))) <= limit
}

// roomWhitespace matches the whitespace removed by JavaScript's String.trim.
func roomWhitespace(character rune) bool {
	switch character {
	case ' ', '\u00a0', '\u1680', '\u2028', '\u2029', '\u202f', '\u205f', '\u3000', '\ufeff':
		return true
	}
	return character >= '\t' && character <= '\r' || character >= '\u2000' && character <= '\u200a'
}

// parseRoomCommand validates the exact selected shape before accepting any room mutation.
func parseRoomCommand(raw json.RawMessage) (roomCommand, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return roomCommand{}, false
	}
	kind, _ := roomString(fields["type"])
	command := roomCommand{kind: kind}
	switch kind {
	case "profile":
		name, ok := trimRoomText(fields["name"], 32)
		color, _ := roomString(fields["color"])
		command.name, command.color = name, color
		return command, len(fields) == 3 && ok && roomColor.MatchString(color)
	case "cursor":
		if len(fields) != 2 {
			return command, false
		}
		raw := fields["point"]
		if string(raw) == "null" {
			return command, true
		}
		point, ok := parseRoomPoint(raw)
		command.point = point
		return command, ok
	case "chat":
		text, ok := trimRoomText(fields["text"], 500)
		command.text = text
		return command, len(fields) == 2 && ok
	case "stroke":
		color, _ := roomString(fields["color"])
		var points []json.RawMessage
		if len(fields) != 3 || !roomColor.MatchString(color) ||
			json.Unmarshal(fields["points"], &points) != nil || len(points) < 2 || len(points) > 200 {
			return command, false
		}
		command.color = color
		command.points = make([]roomPoint, 0, len(points))
		for _, raw := range points {
			point, ok := parseRoomPoint(raw)
			if !ok {
				return command, false
			}
			command.points = append(command.points, *point)
		}
		return command, true
	}
	return command, false
}

// newRoomEventID generates the UUID v4 wire identifier used by the reference app.
func newRoomEventID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	bytes[6] = bytes[6]&0x0f | 0x40
	bytes[8] = bytes[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", bytes[:4], bytes[4:6], bytes[6:8], bytes[8:10], bytes[10:]), nil
}
