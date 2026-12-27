package docker

import "time"

// WorkerCommand is the private entrypoint used by the container runner.
const WorkerCommand = "container-worker"

type workerGrant struct {
	Token    string
	Deadline time.Time
	Command  []string
	Env      map[string]string
}
