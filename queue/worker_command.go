package queue

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

const maxWorkerIntervalMS = 1<<31 - 1

const defaultMaxJobsPerTick = 5

// WorkerPool specifies the queues and capacity supplied by the application.
type WorkerPool struct {
	Queues      []string
	All         bool
	Exclude     []string
	Concurrency int
	// MaxJobsPerTick bounds consecutive deliveries per slot before the backend wait.
	// Zero uses the process setting or the framework default.
	MaxJobsPerTick int
	// Interval configures startup spreading and the delay after a full MariaDB batch.
	Interval time.Duration
	// Stagger spreads initial slot admission independently over one interval.
	Stagger bool
}

// WorkerCommand is the validated selection for a worker console invocation.
type WorkerCommand struct {
	Pools   []WorkerPool
	Name    string
	Once    bool
	Verbose bool
	Help    bool
}

// WorkerHelp describes queue selection and its alternatives before any services open.
const WorkerHelp = `Queue worker

  queue:work [QUEUE | --queue=NAME | --queues=NAME,NAME | --pool=NAME,NAME]
             [--exclude-queues=NAME,NAME] [--name=NAME] [--interval=MS] [--max-jobs=COUNT] [--once] [--verbose]`

// ParseWorkerCommand validates selection before the host starts the requested backend.
// A nil processQueues leaves the process profile unset. An explicit empty profile admits no queues.
func ParseWorkerCommand(args []string, pools map[string]WorkerPool, processQueues *string, defaultQueue string) (WorkerCommand, error) {
	var command WorkerCommand
	var positional string
	options := make(map[string]string)
	for index := 0; index < len(args); index++ {
		argument := args[index]
		if argument == "--help" || argument == "-h" {
			return WorkerCommand{Help: true}, nil
		}
		if argument == "--" {
			if len(args[index+1:]) > 1 || positional != "" && len(args[index+1:]) == 1 {
				return WorkerCommand{}, errors.New("queue:work accepts at most one positional queue")
			}
			if index+1 < len(args) {
				positional = args[index+1]
			}
			break
		}
		if !strings.HasPrefix(argument, "--") {
			if positional != "" || strings.TrimSpace(argument) == "" {
				return WorkerCommand{}, errors.New("queue:work accepts at most one positional queue")
			}
			positional = argument
			continue
		}
		name, value, attached := strings.Cut(argument[2:], "=")
		if _, seen := options[name]; seen {
			return WorkerCommand{}, fmt.Errorf("option --%s must only be passed once", name)
		}
		switch name {
		case "once", "verbose":
			if !attached {
				value = "true"
				if index+1 < len(args) && workerBoolean(args[index+1]) {
					index++
					value = args[index]
				}
			}
			if !workerBoolean(value) {
				return WorkerCommand{}, fmt.Errorf("--%s requires a boolean", name)
			}
		case "queue", "queues", "exclude-queues", "pool", "name", "interval", "max-jobs":
			if !attached && index+1 < len(args) && !strings.HasPrefix(args[index+1], "--") {
				index++
				value = args[index]
			}
			value = strings.TrimSpace(value)
			if value == "" {
				return WorkerCommand{}, fmt.Errorf("--%s requires a non-empty value", name)
			}
		default:
			return WorkerCommand{}, fmt.Errorf("unknown queue worker option --%s", name)
		}
		options[name] = value
	}
	command.Once = options["once"] == "true" || options["once"] == "1"
	command.Verbose = workerEnabled(options["verbose"]) || workerEnabled(os.Getenv("QUEUE_WORKER_VERBOSE")) || workerEnabled(os.Getenv("QUEUE_VERBOSE"))
	command.Name = options["name"]
	if command.Name == "" {
		command.Name = strings.TrimSpace(os.Getenv("QUEUE_WORKER_NAME"))
	}
	if command.Name == "" {
		command.Name = "queue-worker"
	}
	interval := workerInterval(os.Getenv("QUEUE_WORKER_INTERVAL_MS"))
	if explicit := options["interval"]; explicit != "" {
		number, err := strconv.ParseFloat(explicit, 64)
		if err != nil || number < 1 || number > maxWorkerIntervalMS || math.Trunc(number) != number {
			return WorkerCommand{}, errors.New("--interval requires a positive whole number of milliseconds")
		}
		interval = time.Duration(number) * time.Millisecond
	}
	count, _ := parseWorkerBatch(os.Getenv("QUEUE_WORKER_MAX_JOBS_PER_TICK"), false)
	if explicit := options["max-jobs"]; explicit != "" {
		var valid bool
		count, valid = parseWorkerBatch(explicit, true)
		if !valid {
			return WorkerCommand{}, errors.New("--max-jobs requires a positive whole number of deliveries")
		}
	}
	if selection := options["pool"]; selection != "" {
		if positional != "" || options["queue"] != "" || options["queues"] != "" || options["exclude-queues"] != "" {
			return WorkerCommand{}, errors.New("--pool cannot be combined with queue selection flags")
		}
		names := strings.Split(selection, ",")
		if command.Once && len(names) != 1 {
			return WorkerCommand{}, errors.New("--once works one pool at a time")
		}
		seen := make(map[string]bool, len(names))
		for _, name := range names {
			name = strings.TrimSpace(name)
			if name == "" || seen[name] {
				return WorkerCommand{}, errors.New("--pool takes distinct pool names separated by commas")
			}
			pool, ok := pools[name]
			if !ok {
				return WorkerCommand{}, fmt.Errorf("unknown worker pool %q", name)
			}
			pool = pool.withConsoleSettings(interval, count)
			pool, err := normalizeWorkerPool(pool, defaultQueue)
			if err != nil {
				return WorkerCommand{}, fmt.Errorf("pool %q: %w", name, err)
			}
			command.Pools = append(command.Pools, pool)
			seen[name] = true
		}
		return command, nil
	}
	requested := options["queues"]
	single := options["queue"]
	if single == "" {
		single = positional
	}
	if requested != "" && single != "" {
		return WorkerCommand{}, errors.New("use --queues or --queue, not both")
	}
	if requested == "" {
		requested = single
	}
	if requested == "" && processQueues != nil {
		requested = strings.TrimSpace(*processQueues)
		if requested != "*" {
			names := strings.Split(requested, ",")
			names = slices.DeleteFunc(names, func(name string) bool { return strings.TrimSpace(name) == "" })
			if len(names) == 0 {
				return WorkerCommand{}, errors.New("DB3_QUEUES is empty, so this process takes no queues")
			}
			requested = strings.Join(names, ",")
		}
	}
	if requested == "" {
		requested = defaultQueue
	}
	pool := WorkerPool{All: strings.TrimSpace(requested) == "*"}
	if requested != "" && !pool.All {
		pool.Queues = strings.Split(requested, ",")
	}
	if excluded := options["exclude-queues"]; excluded != "" {
		pool.Exclude = strings.Split(excluded, ",")
	}
	pool = pool.withConsoleSettings(interval, count)
	pool, err := normalizeWorkerPool(pool, defaultQueue)
	if err != nil {
		return WorkerCommand{}, err
	}
	command.Pools = []WorkerPool{pool}
	return command, nil
}

// workerBoolean recognizes the console's explicit forms for a boolean selection option.
func workerBoolean(value string) bool {
	return value == "true" || value == "false" || value == "1" || value == "0"
}

// workerEnabled reads the enabled forms used by worker verbosity settings.
func workerEnabled(value string) bool {
	return value == "true" || value == "1" || value == "yes"
}

// workerInterval parses an optional environment interval without overriding defaults on invalid input.
func workerInterval(value string) time.Duration {
	number, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil || math.IsNaN(number) || number < 1 || number > maxWorkerIntervalMS {
		return 0
	}
	return time.Duration(number) * time.Millisecond
}

// withConsoleSettings applies console overrides before the named pool settings.
func (pool WorkerPool) withConsoleSettings(override time.Duration, count int) WorkerPool {
	if override > 0 {
		pool.Interval = override
	} else if pool.Interval == 0 {
		pool.Interval = time.Second
	}
	if pool.Interval > 0 {
		pool.Interval = max(100*time.Millisecond, pool.Interval.Truncate(time.Millisecond))
	}
	if count > 0 {
		pool.MaxJobsPerTick = count
	}
	return pool
}

// parseWorkerBatch accepts positive numeric settings and preserves the console's integer boundary.
func parseWorkerBatch(raw string, whole bool) (int, bool) {
	number, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || math.IsNaN(number) || math.IsInf(number, 0) || number <= 0 || whole && math.Trunc(number) != number {
		return 0, false
	}
	if number >= float64(math.MaxInt) {
		return math.MaxInt, true
	}
	return max(1, int(number)), true
}

// WorkerBatchLimit resolves the shared process setting for worker hosts without a console override.
func WorkerBatchLimit() int {
	if count, valid := parseWorkerBatch(os.Getenv("QUEUE_WORKER_MAX_JOBS_PER_TICK"), false); valid {
		return count
	}
	return defaultMaxJobsPerTick
}

// normalizeWorkerPool snapshots a pool and validates its exact names and exclusions.
func normalizeWorkerPool(pool WorkerPool, defaultQueue string) (WorkerPool, error) {
	if pool.Concurrency == 0 {
		pool.Concurrency = 1
	}
	if pool.Concurrency < 1 || pool.Concurrency > 32 {
		return WorkerPool{}, errors.New("worker concurrency must be between 1 and 32")
	}
	if pool.Interval < 0 || pool.Interval > maxWorkerIntervalMS*time.Millisecond {
		return WorkerPool{}, errors.New("invalid worker interval")
	}
	if pool.MaxJobsPerTick < 1 {
		pool.MaxJobsPerTick = WorkerBatchLimit()
	}
	if !pool.All && pool.Queues == nil {
		if defaultQueue == "" {
			defaultQueue = "default"
		}
		pool.Queues = []string{defaultQueue}
	}
	var err error
	pool.Queues, err = workerNames(pool.Queues)
	if err != nil {
		return WorkerPool{}, err
	}
	pool.Exclude, err = workerNames(pool.Exclude)
	if err != nil {
		return WorkerPool{}, err
	}
	if !pool.All && !slices.ContainsFunc(pool.Queues, func(name string) bool { return !slices.Contains(pool.Exclude, name) }) {
		return WorkerPool{}, errors.New("worker queue selection leaves no eligible queues")
	}
	return pool, nil
}

// workerNames preserves the first occurrence of every exact queue name.
func workerNames(names []string) ([]string, error) {
	var result []string
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" || name == "*" || len(name) > 240 || strings.ContainsRune(name, 0) {
			return nil, errors.New("queue names must be non-empty exact names")
		}
		if !slices.Contains(result, name) {
			result = append(result, name)
		}
	}
	return result, nil
}

// Label summarizes the admission expression for operator logs.
func (pool WorkerPool) Label() string {
	if pool.All {
		return "*"
	}
	return strings.Join(pool.Queues, ", ")
}
