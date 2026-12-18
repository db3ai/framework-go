package notes

import (
	"github.com/db3ai/framework-go/ai"
	"github.com/db3ai/framework-go/apps"
	"github.com/db3ai/framework-go/flows"
	"github.com/db3ai/framework-go/notifications"
	"github.com/db3ai/framework-go/queue"
)

// DurableQueueJobs exposes the MariaDB job contracts Notes can stage or replay from its console.
// Workers configure the providers they need when they process a delivery.
func DurableQueueJobs(runtime *apps.Runtime) []queue.JobType {
	jobs := []queue.JobType{
		ai.QueuedTurnJob(), flows.DurableStepJob(), notifications.FollowUpJob(),
		databaseBackupJob,
		{Name: recoveryJob, Version: recoveryJobVersion},
	}
	for _, app := range runtime.Installations() {
		jobs = append(jobs, app.Jobs...)
	}
	return jobs
}
