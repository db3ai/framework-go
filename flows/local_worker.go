package flows

import "context"

// RunLocalWorker consumes this service's queue in the current process.
// It wakes on each new acceptance or at the next stored retry or lease deadline.
// Other processes that enqueue work need their own worker or a shared wakeup.
func (service *Durable) RunLocalWorker(ctx context.Context, env map[string]string) error {
	if ctx.Err() == nil {
		if _, err := service.KeepSchedules(ctx); err != nil && ctx.Err() == nil {
			return err
		}
	}
	return service.queue.WorkLocal(ctx, service.opts.Queue, service.wake, func(ctx context.Context) (bool, error) {
		return service.ProcessOne(ctx, env)
	})
}
