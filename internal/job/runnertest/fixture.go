package runnertest

import (
	"context"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
)

// Factory isolates each scenario in its own durable namespace.
type Factory func(*testing.T, Options) Fixture

type Options struct {
	Concurrency      int
	RetryOnRateLimit bool
	TTL, Deadline    time.Duration
}

type Result int

const (
	Success Result = iota
	Failure
	RateLimited Result = 75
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
	// HoldStart closes entered at the next prepared launch and waits for resume
	// before the worker can claim execution, without holding a shared store lock.
	HoldStart(entered chan<- struct{}, resume <-chan struct{})
	// Restart abandons volatile clients, preserving storage and live workers.
	Restart()
	Check(context.Context) error
}
