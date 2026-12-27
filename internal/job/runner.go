// Package job reconciles durable runs using the queue's scheduling decisions.
package job

import (
	"context"
	"errors"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// Run describes one observation of a run. ID distinguishes successive uses
// of the same name. Reference belongs to the runner and is passed back unchanged.
type Run struct {
	queue.Entry
	ID, Name, Repository            string
	Rerun                           queue.Trigger
	Settled, CleanupPending, Failed bool
	Reference                       any
}

// Runner persists waiting runs across restarts. Enqueue must atomically apply
// queue.Decide to the repository's current history and honor the predecessor
// check: a rerun is due only if that run still exists and is not settled.
// There may be at most one waiting and one running run per repository.
// Transitions must reject stale observations and be safe to repeat after a
// leader change. Watch must join all work before returning on cancellation.
type Runner interface {
	Enqueue(ctx context.Context, repository string, trigger queue.Trigger, predecessor *Run) (queue.Outcome, error)
	List(ctx context.Context) ([]Run, error)
	// Start owns the credential even on error. It must retain it while a start
	// is possible, returning ErrStartUnknown if the result cannot be confirmed.
	// The boolean says whether this caller should count the confirmed start.
	Start(ctx context.Context, run Run, credential vcs.Credential) (Run, bool, error)
	Drop(ctx context.Context, run Run) error
	// Finished refreshes a completion before cleanup. False means no work remains.
	Finished(ctx context.Context, name string) (Run, bool, error)
	Cleanup(ctx context.Context, run Run, deadline time.Time) error
	// Settle durably consumes a rerun even if cleanup remains pending. Only
	// the first successful settlement returns true for completion accounting.
	Settle(ctx context.Context, run Run, pending bool) (bool, error)
	Watch(ctx context.Context, changed func())
}

// Credentials supplies an opaque credential for one run.
type Credentials interface {
	Acquire(ctx context.Context, repository string) (vcs.Credential, error)
}

// ErrStartUnknown stops further starts in this pass to preserve the limit.
var ErrStartUnknown = errors.New("job start could not be confirmed")

// CleanupBudget bounds credential cleanup across one pass or one rejected start.
const CleanupBudget = 3 * time.Second
