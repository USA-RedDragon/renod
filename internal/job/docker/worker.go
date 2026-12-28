package docker

import (
	"time"

	"github.com/USA-RedDragon/renod/internal/job/worker"
)

// WorkerCommand is the private entrypoint used by the container runner.
const WorkerCommand = "container-worker"

type workerGrant struct {
	Token            string
	Deadline         time.Time
	Command          []string
	Env              map[string]string
	RetryOnRateLimit bool `json:",omitempty"`
}

type workerRateLimited struct{}

func (workerRateLimited) Error() string { return "worker rate limited" }

// WorkerExitCode exposes only a confirmed result of the private container worker.
func WorkerExitCode(err error) int {
	if _, ok := err.(workerRateLimited); ok {
		return worker.RateLimitExitCode
	}
	return 1
}
