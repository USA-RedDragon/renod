package runnertest

import (
	"context"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
)

// Factory isolates each scenario in its own durable namespace.
type Factory func(*testing.T, Options) Fixture

type Options struct {
	Concurrency   int
	TTL, Deadline time.Duration
}

type Result int

const (
	Success Result = iota
	Failure
)

// Evidence records worker IDs in execution order, including repeated starts,
// and the current credential owner IDs in arbitrary order. It must not be
// inferred from Runner.List or controller metrics.
type Evidence struct {
	Starts, Exits, Owners []string
}

type Fixture interface {
	// Open creates an independent handle. A nil issuer is enqueue-only.
	Open(Issuer) job.Runner
	// Finish releases a controlled worker and waits for its terminal result.
	Finish(id string, result Result)
	Observe() Evidence
	// Restart abandons volatile clients, preserving storage and live workers.
	Restart()
	Check(context.Context) error
}
