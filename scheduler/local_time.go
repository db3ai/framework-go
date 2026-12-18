package scheduler

import (
	_ "embed"
	"errors"
	"regexp"
	"strings"
	"time"
)

// TimeDisambiguation governs how a requested local time resolves at a clock change.
type TimeDisambiguation string

const (
	// RejectTimeChange refuses skipped and repeated local times.
	RejectTimeChange TimeDisambiguation = "reject"
	// EarlierTime selects the earlier UTC instant at a clock change.
	EarlierTime TimeDisambiguation = "earlier"
	// LaterTime selects the later UTC instant at a clock change.
	LaterTime TimeDisambiguation = "later"
	// CompatibleTime selects the earlier repeat or moves a skipped time forward by the gap.
	CompatibleTime TimeDisambiguation = "compatible"
)

var localDateTimePattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}(?::[0-5][0-9](?:\.[0-9]{1,9})?)?$`)
var timezoneNamePattern = regexp.MustCompile(`^[A-Za-z0-9_./+-]+$`)

// IANA identifiers and links shipped in the Go toolchain zoneinfo.zip.
//
//go:embed timezone_names.txt
var timezoneNames string

// ResolveLocalDateTime resolves an ISO local datetime in a named IANA timezone.
// The result is UTC and retains up to nine fractional second digits. Use RejectTimeChange
// for application input that must identify one existing local time.
func ResolveLocalDateTime(value, timezone string, policy TimeDisambiguation) (time.Time, error) {
	switch policy {
	case RejectTimeChange, EarlierTime, LaterTime, CompatibleTime:
	default:
		return time.Time{}, errors.New("choose a local time policy of reject, earlier, later or compatible")
	}
	if !localDateTimePattern.MatchString(value) {
		return time.Time{}, errors.New("an ISO local date and time is required")
	}
	layout := "2006-01-02T15:04"
	if len(value) > len(layout) {
		layout += ":05"
	}
	wall, err := time.Parse(layout, value)
	if err != nil {
		return time.Time{}, errors.New("an ISO local date and time is required")
	}
	location, err := namedTimezone(timezone)
	if err != nil {
		return time.Time{}, err
	}
	return resolveWallTime(wall, location, policy)
}

// CalendarDateInTimeZone returns the ISO calendar day of an instant in the selected timezone.
func CalendarDateInTimeZone(instant time.Time, timezone string) (string, error) {
	location, err := namedTimezone(timezone)
	if err != nil {
		return "", err
	}
	return instant.In(location).Format(time.DateOnly), nil
}

// namedTimezone accepts case-insensitive IANA identifiers and links without consulting the host's local zone.
func namedTimezone(name string) (*time.Location, error) {
	invalid := errors.New("a named IANA timezone is required")
	if !timezoneNamePattern.MatchString(name) {
		return nil, invalid
	}
	for line := range strings.Lines(timezoneNames) {
		identifier := strings.TrimSuffix(line, "\n")
		if strings.EqualFold(identifier, name) {
			if location, err := time.LoadLocation(identifier); err == nil {
				return location, nil
			}
			break
		}
	}
	return nil, invalid
}

// resolveWallTime checks both adjacent offsets to retain folds and preserve the requested position within a gap.
func resolveWallTime(wall time.Time, location *time.Location, policy TimeDisambiguation) (time.Time, error) {
	_, before := wall.Add(-24 * time.Hour).In(location).Zone()
	_, after := wall.Add(24 * time.Hour).In(location).Zone()
	first := wall.Add(-time.Duration(before) * time.Second)
	last := wall.Add(-time.Duration(after) * time.Second)
	if first.Equal(last) {
		return first, nil
	}
	firstMatches := matchesWallTime(first, wall, location)
	lastMatches := matchesWallTime(last, wall, location)
	if firstMatches && !lastMatches {
		return first, nil
	}
	if lastMatches && !firstMatches {
		return last, nil
	}
	if policy == RejectTimeChange {
		if firstMatches {
			return time.Time{}, errors.New("the local time occurs twice in this timezone")
		}
		return time.Time{}, errors.New("the local time is skipped in this timezone")
	}
	if last.Before(first) {
		first, last = last, first
	}
	if policy == EarlierTime || (policy == CompatibleTime && firstMatches) {
		return first, nil
	}
	return last, nil
}

// matchesWallTime projects the candidate with its actual offset before comparing calendar components.
func matchesWallTime(instant, wall time.Time, location *time.Location) bool {
	_, offset := instant.In(location).Zone()
	return instant.Add(time.Duration(offset) * time.Second).Equal(wall)
}
