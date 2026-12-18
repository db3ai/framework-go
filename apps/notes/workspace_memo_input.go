package notes

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/db3ai/framework-go/apps"
)

const memoLinePattern = `^\d+$`

var memoDecimal = regexp.MustCompile(memoLinePattern)

// parseMemoScope selects the authorized path field using the declared object shape.
func parseMemoScope(input apps.RouteValue) (apps.RouteValue, *apps.RouteInputIssue) {
	fields, _ := input.Value.(map[string]any)
	id, present := fields["organization"]
	if _, ok := id.(string); !ok {
		return apps.RouteValue{}, memoTypeIssue([]string{"organization"}, "string", apps.RouteValue{Value: id, Present: present})
	}
	return apps.RouteValue{Value: map[string]any{"organization": id}, Present: true}, nil
}

// parseMemoWindow selects decimal line options, supplies the start default and drops undeclared query fields.
func parseMemoWindow(input apps.RouteValue) (apps.RouteValue, *apps.RouteInputIssue) {
	query, _ := input.Value.(map[string]any)
	decoded := map[string]any{"start": 1}
	for _, bound := range []struct {
		field   string
		maximum int
	}{{"limit", 50}, {"start", 4097}} {
		value, supplied := query[bound.field]
		if !supplied {
			continue
		}
		line, issue := parseMemoLine(bound.field, value, bound.maximum)
		if issue != nil {
			return apps.RouteValue{}, issue
		}
		decoded[bound.field] = line
	}
	return apps.RouteValue{Value: decoded, Present: true}, nil
}

// parseMemoLine applies the decimal input shape and the bounds of the transformed number.
func parseMemoLine(field string, value any, maximum int) (int, *apps.RouteInputIssue) {
	path := []string{field}
	text, ok := value.(string)
	if !ok {
		return 0, memoTypeIssue(path, "string", apps.RouteValue{Value: value, Present: true})
	}
	if !memoDecimal.MatchString(text) {
		return 0, &apps.RouteInputIssue{Path: path, Message: "Invalid string: must match pattern /" + memoLinePattern + "/"}
	}
	line, _ := strconv.ParseFloat(text, 64)
	switch {
	case math.IsInf(line, 1):
		return 0, &apps.RouteInputIssue{Path: path, Message: "Invalid input: expected number, received Infinity"}
	case line > 9007199254740991:
		return 0, &apps.RouteInputIssue{Path: path, Message: "Too big: expected int to be <=9007199254740991"}
	case line < 1:
		return 0, &apps.RouteInputIssue{Path: path, Message: "Too small: expected number to be >=1"}
	case line > float64(maximum):
		return 0, &apps.RouteInputIssue{Path: path, Message: fmt.Sprintf("Too big: expected number to be <=%d", maximum)}
	}
	return int(line), nil
}

// parseMemoBody checks only the request shape. The memo write separately enforces its byte limit.
func parseMemoBody(input apps.RouteValue) (apps.RouteValue, *apps.RouteInputIssue) {
	fields, ok := input.Value.(map[string]any)
	if !ok {
		return apps.RouteValue{}, memoTypeIssue(nil, "object", input)
	}
	value, present := fields["text"]
	text, ok := value.(string)
	if !ok {
		return apps.RouteValue{}, memoTypeIssue([]string{"text"}, "string", apps.RouteValue{Value: value, Present: present})
	}
	if utf8.RuneCountInString(text) > 4096 {
		return apps.RouteValue{}, &apps.RouteInputIssue{Path: []string{"text"}, Message: "Too big: expected string to have <=4096 characters"}
	}
	if len(fields) != 1 {
		return apps.RouteValue{}, &apps.RouteInputIssue{Message: "Unrecognized memo fields."}
	}
	return input, nil
}

// memoTypeIssue describes a rejected field without returning its value.
func memoTypeIssue(path []string, expected string, input apps.RouteValue) *apps.RouteInputIssue {
	return &apps.RouteInputIssue{Path: path, Message: "Invalid input: expected " + expected + ", received " + input.Kind()}
}

// readMemoWindow preserves line breaks within a one-based window of the saved text.
func readMemoWindow(text string, query map[string]any) string {
	start := query["start"].(int)
	limit, limited := query["limit"].(int)
	if start == 1 && !limited {
		return text
	}
	lines := strings.Split(text, "\n")
	first := min(start-1, len(lines))
	end := len(lines)
	if limited {
		end = min(first+limit, end)
	}
	return strings.Join(lines[first:end], "\n")
}
