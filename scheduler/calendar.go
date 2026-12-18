// Package scheduler keeps recurring application work in the durable queue.
package scheduler

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var dailyTime = regexp.MustCompile(`^([01][0-9]|2[0-3]):([0-5][0-9])$`)

// Cadence is a validated minute, hourly or local daily recurrence.
// Use the constructors to supply the same calendar policy as the TypeScript scheduler.
type Cadence struct {
	interval    time.Duration
	location    *time.Location
	localMinute int
	timing      string
}

// EveryMinutes aligns runs to UTC minutes divisible by the supplied interval.
func EveryMinutes(minutes int) (Cadence, error) {
	if minutes < 1 || minutes > 30 || 60%minutes != 0 {
		return Cadence{}, errors.New("a minute interval must divide 60 and be between 1 and 30")
	}
	timing := "Every minute"
	if minutes > 1 {
		timing = fmt.Sprintf("Every %d minutes", minutes)
	}
	return Cadence{interval: time.Duration(minutes) * time.Minute, timing: timing}, nil
}

// Hourly aligns runs to minute zero of every UTC hour.
func Hourly() Cadence { return Cadence{interval: time.Hour, timing: "Hourly"} }

// DailyAt selects a local HH:MM time in a named IANA timezone.
// A skipped local minute has no run, and each UTC instance of a repeated minute is eligible.
func DailyAt(localTime, timezone string) (Cadence, error) {
	localTime = strings.TrimSpace(localTime)
	timezone = strings.TrimSpace(timezone)
	match := dailyTime.FindStringSubmatch(localTime)
	if match == nil || timezone == "" || timezone == "Local" {
		return Cadence{}, errors.New("a daily schedule requires HH:MM and an IANA timezone")
	}
	location, err := time.LoadLocation(timezone)
	if err != nil {
		return Cadence{}, errors.New("a daily schedule requires an IANA timezone")
	}
	hour, _ := strconv.Atoi(match[1])
	minute, _ := strconv.Atoi(match[2])
	return Cadence{location: location, localMinute: hour*60 + minute, timing: "Daily at " + localTime + " " + timezone}, nil
}

// Timing returns the shared human-readable label captured on each occurrence.
func (cadence Cadence) Timing() string { return cadence.timing }

// NextAfter returns the first matching UTC minute strictly after this instant.
func (cadence Cadence) NextAfter(after time.Time) (time.Time, error) {
	if cadence.timing == "" || after.IsZero() {
		return time.Time{}, errors.New("a valid schedule and evaluation time are required")
	}
	after = after.UTC()
	if cadence.interval != 0 {
		return after.Truncate(cadence.interval).Add(cadence.interval), nil
	}
	first := after.Truncate(time.Minute).Add(time.Minute)
	end := first.Add(72 * time.Hour)
	// Follow UTC minutes so a folded wall-clock time can be returned twice.
	for minute := first; minute.Before(end); minute = minute.Add(time.Minute) {
		local := minute.In(cadence.location)
		if local.Hour()*60+local.Minute() == cadence.localMinute {
			return minute, nil
		}
	}
	return time.Time{}, errors.New("the daily schedule has no matching local time in the next three days")
}
