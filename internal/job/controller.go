package job

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// ErrInvalidRepository is returned for a name not accepted by the provider.
var ErrInvalidRepository = errors.New("invalid repository name")

// Controller serializes requests and reconciles the runner's durable state.
type Controller struct {
	valid       func(string) bool
	runner      Runner
	credentials vcs.Credentials
	concurrency int
	metrics     *metrics.Metrics
	wake        chan struct{}
	arrivals    chan struct{}
	mu          chan struct{}
	retryAt     map[string]time.Time
	nextRun     time.Time
}

// New returns a controller. Enqueue alone needs no credentials.
func New(runner Runner, credentials vcs.Credentials, concurrency int, m *metrics.Metrics) *Controller {
	return NewWithValidation(runner, credentials, concurrency, m, vcs.OwnerNames().Valid)
}

// NewWithValidation applies the same provider boundary to new and recovered work.
func NewWithValidation(runner Runner, credentials vcs.Credentials, concurrency int, m *metrics.Metrics, valid func(string) bool) *Controller {
	m.ConcurrencyLimit.Set(float64(concurrency))
	return &Controller{valid: valid, runner: runner, credentials: credentials, concurrency: concurrency, metrics: m,
		wake: make(chan struct{}, 1), arrivals: make(chan struct{}, 1), mu: make(chan struct{}, 1), retryAt: map[string]time.Time{}}
}

func (q *Controller) signal(change Change) {
	wake := q.wake
	if change == Arrival {
		wake = q.arrivals
	}
	select {
	case wake <- struct{}{}:
	default:
	}
}

func (q *Controller) lock(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case q.mu <- struct{}{}:
		if err := ctx.Err(); err != nil {
			q.unlock()
			return err
		}
		return nil
	}
}

func (q *Controller) unlock() { <-q.mu }

// Enqueue queues a run for the repository unless one is waiting already.
func (q *Controller) Enqueue(ctx context.Context, repository string, trigger queue.Trigger) (queue.Outcome, error) {
	if !q.valid(repository) {
		return "", fmt.Errorf("%w: %q", ErrInvalidRepository, repository)
	}
	if err := q.lock(ctx); err != nil {
		return "", err
	}
	defer q.unlock()
	outcome, err := q.runner.Enqueue(ctx, repository, trigger, nil)
	if err != nil {
		return "", err
	}
	slog.Debug("Run requested", "repository", repository, "trigger", trigger, "outcome", outcome)
	if outcome == queue.Queued {
		q.signal(Arrival)
	} else {
		q.signal(Immediate)
	}
	return outcome, nil
}
