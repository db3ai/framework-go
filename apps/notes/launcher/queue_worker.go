package launcher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/apps/notes"
	"github.com/db3ai/framework-go/queue"
)

// previewConsoleWorker runs declared preview handlers in the operator's selected pools.
type previewConsoleWorker interface {
	// WorkConsole drains admitted attempts before returning and never starts a web role.
	WorkConsole(context.Context, queue.WorkerCommand, func(context.Context, notes.PreviewRequest) (notes.Preview, error), func(context.Context, notes.PreviewRequest, string), *notes.WorkspaceSummary, io.Writer) error
}

// parseNotesWorker resolves the Notes application's named pool admission and Cloud profile.
func parseNotesWorker(args []string) (queue.WorkerCommand, error) {
	pools := map[string]queue.WorkerPool{
		"previews":       {Queues: []string{notes.PreviewQueueName}, Concurrency: 2, Interval: 300 * time.Millisecond, Stagger: true},
		"preview-repair": {Queues: []string{"notes-repair"}, Interval: 800 * time.Millisecond},
		"summaries":      {Queues: []string{"notes-scheduled"}, Concurrency: 2, Interval: 300 * time.Millisecond, Stagger: true},
		"summary-repair": {Queues: []string{"notes-summary-repair"}, Interval: 800 * time.Millisecond},
	}
	var profile *string
	if queues, configured := os.LookupEnv("DB3_QUEUES"); configured {
		profile = &queues
	}
	return queue.ParseWorkerCommand(args, pools, profile, os.Getenv("QUEUE_NAME"))
}

// checkConsoleWorkerBackend rejects unsupported worker configurations before runtime admission.
func checkConsoleWorkerBackend(factory RedisPreviewFactory) error {
	switch driver := queueDriver(); driver {
	case "database":
		return nil
	case "redis":
		if factory == nil {
			return errors.New("this Notes executable was built without the Redis queue adapter")
		}
	default:
		return fmt.Errorf("unsupported queue driver %q", driver)
	}
	return nil
}

// runNotesWorker uses a real Notes runtime and releases admission only after the backend drains.
func runNotesWorker(startup context.Context, runtime *apps.Runtime, app *notes.HTTP, factory RedisPreviewFactory, command queue.WorkerCommand) (runErr error) {
	quit, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	release, err := runtime.Enter()
	if err != nil {
		return err
	}
	defer release()
	if queueDriver() == "database" {
		return app.WorkSQL(quit, command, workflowEnvironment(), os.Stdout)
	}
	previews, err := openOperatorRedis(startup, factory)
	if err != nil {
		return err
	}
	defer func() { runErr = errors.Join(runErr, previews.Close()) }()
	worker, supported := previews.(previewConsoleWorker)
	if !supported {
		return errors.New("the Redis queue adapter does not expose worker commands")
	}
	return worker.WorkConsole(quit, command, app.RenderPreview, app.PublishPreviewReady, notes.RunningWorkspaceSummary(runtime), os.Stdout)
}
