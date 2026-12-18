package scheduler

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strings"
)

// CommandSource exposes declarations, immediate dispatch and retained history to trusted operators.
type CommandSource interface {
	Definitions() []Description
	RunNow(context.Context, string) (Occurrence, error)
	History(context.Context, string, int) ([]Occurrence, error)
}

// RunCommand serves the framework scheduler command set on the caller's output.
// The application owns configuration and pool lifetime. Running a schedule
// acknowledges the queued delivery without executing the job handler.
func (scheduler *Scheduler) RunCommand(ctx context.Context, args []string, out io.Writer) error {
	return RunCommand(ctx, args, out, scheduler)
}

// RunCommand serves one console for the scheduling services installed by the application.
func RunCommand(ctx context.Context, args []string, out io.Writer, sources ...CommandSource) error {
	if len(args) == 0 {
		return errors.New("a scheduler command is required")
	}
	switch args[0] {
	case "scheduler:list":
		if len(args) != 1 {
			return errors.New("scheduler:list takes no arguments")
		}
		definitions, _, err := commandDefinitions(sources)
		if err != nil {
			return err
		}
		for _, definition := range definitions {
			line := definition.Name + "\t" + definition.Timing
			if definition.JobName != "" {
				line += "\t" + definition.JobName
			}
			if _, err := fmt.Fprintln(out, line); err != nil {
				return err
			}
		}
		return nil
	case "scheduler:run":
		if len(args) != 2 || strings.HasPrefix(args[1], "-") {
			return errors.New("scheduler:run requires a schedule name")
		}
		_, owners, err := commandDefinitions(sources)
		if err != nil {
			return err
		}
		owner, found := owners[args[1]]
		if !found {
			return fmt.Errorf("there is no schedule named %q", args[1])
		}
		run, err := owner.RunNow(ctx, args[1])
		if err != nil {
			if errors.Is(err, ErrUnknownSchedule) {
				return fmt.Errorf("there is no schedule named %q", args[1])
			}
			return err
		}
		_, err = fmt.Fprintf(out, "[scheduler] Queued %s (%s).\n", run.Name, run.ID)
		return err
	case "scheduler:history":
		return writeHistory(ctx, args[1:], out, sources)
	default:
		return fmt.Errorf("unknown scheduler command %q", args[0])
	}
}

// commandDefinitions keeps names unambiguous across the services sharing this console.
func commandDefinitions(sources []CommandSource) ([]Description, map[string]CommandSource, error) {
	var definitions []Description
	owners := make(map[string]CommandSource)
	for _, source := range sources {
		for _, definition := range source.Definitions() {
			if _, exists := owners[definition.Name]; exists {
				return nil, nil, fmt.Errorf("duplicate schedule %q", definition.Name)
			}
			owners[definition.Name] = source
			definitions = append(definitions, definition)
		}
	}
	slices.SortFunc(definitions, func(a, b Description) int { return strings.Compare(a.Name, b.Name) })
	return definitions, owners, nil
}

// writeHistory projects the current durable lifecycle and bounded diagnostics for operators.
func writeHistory(ctx context.Context, args []string, out io.Writer, sources []CommandSource) error {
	flags := flag.NewFlagSet("scheduler:history", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	limit := flags.Int("limit", 25, "Maximum runs to return")
	status := flags.String("status", "", "Filter by occurrence status")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("scheduler:history accepts --limit and --status")
	}
	if err := CheckHistoryFilters(*status, *limit); err != nil {
		return err
	}
	var runs []Occurrence
	for _, source := range sources {
		recent, err := source.History(ctx, *status, *limit)
		if err != nil {
			return err
		}
		runs = append(runs, recent...)
	}
	slices.SortFunc(runs, func(a, b Occurrence) int {
		if order := b.ScheduledFor.Compare(a.ScheduledFor); order != 0 {
			return order
		}
		return strings.Compare(b.ID, a.ID)
	})
	if len(runs) == 0 {
		_, err := fmt.Fprintln(out, "[scheduler] No scheduled runs found.")
		return err
	}
	for _, run := range runs[:min(len(runs), *limit)] {
		job := run.JobID
		if job == "" {
			job = "-"
		}
		message, _, _ := strings.Cut(run.LastError, "\n")
		if message == "" {
			message = "-"
		}
		if _, err := fmt.Fprintf(out, "%s\t%s\t%s\t%s\t%d\t%s\n", run.ScheduledFor.Format("2006-01-02T15:04:05.000Z"), run.Name, run.Status, job, run.Attempts, message); err != nil {
			return err
		}
	}
	return nil
}
