package launcher

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/db3ai/framework-go/scheduler"
)

// resolveLocalTime reports a user's proposed schedule without opening a database or enqueuing work.
func resolveLocalTime(args []string) error {
	if len(args) == 1 && args[0] == "--help" {
		_, err := fmt.Fprintln(os.Stdout, "notes:resolve-local-time LOCAL_DATETIME TIMEZONE [POLICY]")
		return err
	}
	if len(args) < 2 || len(args) > 3 {
		return errors.New("use notes:resolve-local-time LOCAL_DATETIME TIMEZONE [POLICY]")
	}
	policy := scheduler.RejectTimeChange
	if len(args) == 3 {
		policy = scheduler.TimeDisambiguation(args[2])
	}
	instant, err := scheduler.ResolveLocalDateTime(args[0], args[1], policy)
	if err != nil {
		return err
	}
	day, err := scheduler.CalendarDateInTimeZone(instant, args[1])
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Instant      string `json:"instant"`
		CalendarDate string `json:"calendarDate"`
	}{Instant: formatResolvedInstant(instant), CalendarDate: day})
}

// formatResolvedInstant uses the extended ISO year when a timezone offset crosses the four-digit boundary.
func formatResolvedInstant(instant time.Time) string {
	if year := instant.Year(); year < 0 || year > 9999 {
		return fmt.Sprintf("%+07d%s", year, instant.Format("-01-02T15:04:05.999999999Z07:00"))
	}
	return instant.Format(time.RFC3339Nano)
}
