package scheduler

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/db3ai/framework-go/queue"
)

var queueIdentifier = regexp.MustCompile(`^[A-Za-z0-9_.:-]+$`)

// ErrUnknownSchedule indicates that a manual run named an undeclared schedule.
var ErrUnknownSchedule = errors.New("unknown schedule")

// Definition binds a named calendar to a versioned queue job and its JSON payload.
type Definition struct {
	Name        string
	Queue       string
	Job         queue.JobType
	Cadence     Cadence
	Payload     json.RawMessage
	MaxAttempts int
}

// Contract describes the exact scheduling behavior two releases must share.
// It retains only a digest of the scheduled payload.
type Contract struct {
	Name          string        `json:"name"`
	Queue         string        `json:"queue"`
	Job           queue.JobType `json:"job"`
	Timing        string        `json:"timing"`
	PayloadDigest string        `json:"payloadDigest"`
	MaxAttempts   int           `json:"maxAttempts"`
}

// Contract returns the persisted behavior of a schedule using the same defaults as New.
func (definition Definition) Contract() (Contract, error) {
	binding, err := normalizeDefinition(definition)
	if err != nil {
		return Contract{}, err
	}
	return Contract{
		Name: binding.Name, Queue: binding.Queue, Job: binding.Job, Timing: binding.Cadence.Timing(),
		PayloadDigest: fmt.Sprintf("%x", sha256.Sum256(binding.Payload)), MaxAttempts: binding.MaxAttempts,
	}, nil
}

// Description is the operator-visible declaration. Job payloads stay private.
type Description struct {
	Name    string `json:"name"`
	Timing  string `json:"timing"`
	JobName string `json:"jobName"`
	Queue   string `json:"queue"`
}

// Occurrence correlates a UTC run with its durable job.
type Occurrence struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	ScheduledFor time.Time `json:"scheduledFor"`
	Timing       string    `json:"timing"`
	Queue        string    `json:"queue"`
	JobName      string    `json:"jobName"`
	JobID        string    `json:"jobId,omitempty"`
	Status       string    `json:"status"`
	Attempts     int       `json:"attempts"`
	LastError    string    `json:"lastError,omitempty"`
}

// Scheduler keeps future occurrences in the same durable queue as application jobs.
// The scheduler owns no background process or database connection.
type Scheduler struct {
	pool        *sql.DB
	work        *queue.Queue
	definitions map[string]Definition
	names       []string
	manualWake  func(context.Context, Occurrence)
}

// WithManualWake returns a scheduler that signals the host after a manual run commits.
// The callback should bound its work and report transport errors independently of the receipt.
func (scheduler *Scheduler) WithManualWake(notify func(context.Context, Occurrence)) *Scheduler {
	configured := *scheduler
	configured.manualWake = notify
	return &configured
}

// New validates and copies one host's registered schedules without publishing any jobs.
func New(pool *sql.DB, definitions ...Definition) (*Scheduler, error) {
	work, err := queue.New(pool)
	if err != nil {
		return nil, err
	}
	return NewWithQueue(work, definitions...)
}

// NewWithQueue shares the host's configured producer, including its recorded job
// factories. The occurrence and its job use that queue's own database transaction.
func NewWithQueue(work *queue.Queue, definitions ...Definition) (*Scheduler, error) {
	if work == nil || work.Database() == nil {
		return nil, errors.New("a durable queue is required to schedule jobs")
	}
	scheduler := &Scheduler{pool: work.Database(), work: work, definitions: make(map[string]Definition, len(definitions))}
	for _, input := range definitions {
		definition, err := normalizeDefinition(input)
		if err != nil {
			return nil, err
		}
		if _, exists := scheduler.definitions[definition.Name]; exists {
			return nil, fmt.Errorf("duplicate schedule %q", definition.Name)
		}
		scheduler.definitions[definition.Name] = definition
		scheduler.names = append(scheduler.names, definition.Name)
	}
	slices.Sort(scheduler.names)
	return scheduler, nil
}

// normalizeDefinition applies queue-compatible defaults and owns the caller's JSON bytes.
func normalizeDefinition(definition Definition) (Definition, error) {
	if definition.Name == "" {
		definition.Name = definition.Job.Name
	}
	definition.Name = strings.TrimSpace(definition.Name)
	if definition.Queue == "" {
		definition.Queue = "default"
	}
	if len(definition.Payload) == 0 {
		definition.Payload = json.RawMessage(`{}`)
	}
	if definition.MaxAttempts == 0 {
		definition.MaxAttempts = queue.DefaultMaxAttempts
	}
	if definition.Name == "" || !utf8.ValidString(definition.Name) || len(utf16.Encode([]rune(definition.Name))) > 255 ||
		!queueIdentifier.MatchString(definition.Job.Name) || len(definition.Job.Name) > 120 || definition.Job.Version == 0 ||
		!queueIdentifier.MatchString(definition.Queue) || len(definition.Queue) > 80 || definition.Cadence.Timing() == "" ||
		definition.MaxAttempts < 0 || definition.MaxAttempts > 100 || len(definition.Payload) > 256<<10 ||
		!json.Valid(definition.Payload) {
		return Definition{}, errors.New("invalid scheduled job definition")
	}
	definition.Payload = slices.Clone(definition.Payload)
	return definition, nil
}

// Definitions returns stable public descriptions ordered by schedule name.
func (scheduler *Scheduler) Definitions() []Description {
	descriptions := make([]Description, 0, len(scheduler.names))
	for _, name := range scheduler.names {
		definition := scheduler.definitions[name]
		descriptions = append(descriptions, Description{name, definition.Cadence.Timing(), definition.Job.Name, definition.Queue})
	}
	return descriptions
}

// Keep queues the next future run of each schedule using the database clock.
// Every process that consumes scheduled work can call this once at startup.
func (scheduler *Scheduler) Keep(ctx context.Context) ([]Occurrence, error) {
	return scheduler.KeepJobs(ctx, nil)
}

// KeepJobs queues the next future slot for declarations accepted by the worker.
// A nil selector keeps every configured schedule.
func (scheduler *Scheduler) KeepJobs(ctx context.Context, accepts func(queue.JobType) bool) ([]Occurrence, error) {
	now, err := databaseTime(ctx, scheduler.pool)
	if err != nil {
		return nil, err
	}
	return scheduler.keepMatching(ctx, now, "", accepts)
}

// KeepAt evaluates recurring slots from an explicit instant. The queue's clock still governs delivery.
func (scheduler *Scheduler) KeepAt(ctx context.Context, after time.Time) ([]Occurrence, error) {
	return scheduler.keepMatching(ctx, after, "", nil)
}

// QueueNextRuns restores future occurrences for a job or schedule prefix after a refused change.
func (scheduler *Scheduler) QueueNextRuns(ctx context.Context, jobPrefix string) ([]Occurrence, error) {
	jobPrefix = strings.TrimSpace(jobPrefix)
	if jobPrefix == "" {
		return nil, errors.New("a nonempty job prefix is required")
	}
	now, err := databaseTime(ctx, scheduler.pool)
	if err != nil {
		return nil, err
	}
	return scheduler.keepMatching(ctx, now, jobPrefix, nil)
}

// keepMatching reconciles future occurrences selected by a literal prefix and worker admission.
func (scheduler *Scheduler) keepMatching(ctx context.Context, after time.Time, prefix string, accepts func(queue.JobType) bool) ([]Occurrence, error) {
	runs := make([]Occurrence, 0, len(scheduler.names))
	for _, name := range scheduler.names {
		definition := scheduler.definitions[name]
		if !strings.HasPrefix(definition.Job.Name, prefix) && !strings.HasPrefix(name, prefix) {
			continue
		}
		if accepts != nil && !accepts(definition.Job) {
			continue
		}
		run, err := scheduler.keepOne(ctx, definition, after)
		if err != nil {
			return runs, err
		}
		runs = append(runs, run)
	}
	return runs, nil
}

// keepOne resolves one future slot and repairs its acceptance if the queue record is missing.
func (scheduler *Scheduler) keepOne(ctx context.Context, definition Definition, after time.Time) (Occurrence, error) {
	due, err := definition.Cadence.NextAfter(after)
	if err != nil {
		return Occurrence{}, err
	}
	run, _, err := scheduler.accept(ctx, definition, due, false)
	return run, err
}

// RunNow enqueues a manual run beside the regular cadence. It never executes the handler.
func (scheduler *Scheduler) RunNow(ctx context.Context, name string) (Occurrence, error) {
	now, err := databaseTime(ctx, scheduler.pool)
	if err != nil {
		return Occurrence{}, err
	}
	return scheduler.RunNowAt(ctx, name, now)
}

// RunNowAt queues immediate work with the first free occurrence identity in the next 60 labeled seconds.
func (scheduler *Scheduler) RunNowAt(ctx context.Context, name string, at time.Time) (Occurrence, error) {
	definition, registered := scheduler.definitions[name]
	if !registered {
		return Occurrence{}, ErrUnknownSchedule
	}
	at = at.UTC().Truncate(time.Second)
	for offset := range 60 {
		run, accepted, err := scheduler.accept(ctx, definition, at.Add(time.Duration(offset)*time.Second), true)
		if err != nil {
			return Occurrence{}, err
		}
		if accepted {
			if scheduler.manualWake != nil {
				scheduler.manualWake(ctx, run)
			}
			return run, nil
		}
	}
	return Occurrence{}, errors.New("the schedule has a run for each second of the next minute")
}

// OnClaim queues the next future run before a scheduled job is executed.
// Work that does not belong to a registered schedule passes through unchanged.
func (scheduler *Scheduler) OnClaim(ctx context.Context, job queue.Job) error {
	var name string
	var due int64
	err := scheduler.pool.QueryRowContext(ctx, `SELECT schedule_name,scheduled_for
		FROM db3_go_scheduled_occurrences WHERE job_id=? AND queue_name=?`, job.ID, job.Queue).Scan(&name, &due)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	definition, exists := scheduler.definitions[name]
	if !exists {
		return nil
	}
	now, err := databaseTime(ctx, scheduler.pool)
	if err != nil {
		return err
	}
	if scheduled := time.Unix(due, 0); scheduled.After(now) {
		now = scheduled
	}
	_, err = scheduler.keepOne(ctx, definition, now)
	return err
}

// Worker wires automatic schedule advancement into the ordinary handler and lease lifecycle.
func (scheduler *Scheduler) Worker(handlers map[queue.JobType]queue.Handler, leaseFor, retryAfter time.Duration) queue.Worker {
	return queue.Worker{
		Queue: scheduler.work, Handlers: handlers, LeaseFor: leaseFor, RetryAfter: retryAfter,
		BeforeHandle: scheduler.OnClaim,
	}
}
