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
// A retryable completion carries FinishedAt; NotBefore and RetryCount belong
// to an automatically queued attempt and do not apply to a promoted request.
type Run struct {
	queue.Entry
	ID, Name, Repository            string
	Rerun                           queue.Trigger
	Settled, CleanupPending, Failed bool
	Retryable                       bool
	RetryCount                      int
	NotBefore                       time.Time
	Reference                       any
	// StartedAt and FinishedAt are the runner's actual lifecycle timestamps, or
	// zero if unavailable. Local runners use process start and exit; Docker runners
	// use the container's timestamps. Do not substitute reconciliation times.
	StartedAt, FinishedAt time.Time
}

// Change describes why the runner woke the controller.
type Change uint8

const (
	// Immediate requests reconciliation without waiting for arrivals to batch.
	Immediate Change = iota
	// Arrival reports a newly created waiting run.
	Arrival
)

// Runner persists waiting runs across restarts. Enqueue must atomically apply
// queue.Decide to the repository's current history and honor the predecessor
// check: a rerun is due only if that run still exists and is not settled.
// For TriggerRetry, persist the refreshed predecessor's NextRetry time and the
// incremented RetryCount. A higher-priority request replaces the retry.
// There may be at most one waiting and one running run per repository.
// Transitions must reject stale observations and be safe to repeat after a
// leader change. List must account for or fence any unconfirmed start before
// returning a snapshot. Start must reject a superseded plan, even when an old
// caller resumes after handover. Neither late requests nor lost responses may
// let serial dispatchers exceed their shared limit of active runs.
// Watch must join all work before returning on cancellation.
type Runner interface {
	Enqueue(ctx context.Context, repository string, trigger queue.Trigger, predecessor *Run) (queue.Outcome, error)
	List(ctx context.Context) ([]Run, error)
	// Start owns the credential even on error. It must retain it while a start
	// is possible, returning ErrStartUnknown if the result cannot be confirmed.
	// The boolean says whether this caller should count the confirmed launch.
	// Launch confirmation ends queue wait, even if StartedAt is not known yet.
	Start(ctx context.Context, run Run, credential vcs.Credential) (Run, bool, error)
	Drop(ctx context.Context, run Run) error
	// Finished refreshes a completion before cleanup. False means no work remains.
	Finished(ctx context.Context, name string) (Run, bool, error)
	// Cleanup may run concurrently on finished snapshots. It must honor
	// cancellation and must not release credentials for another run.
	Cleanup(ctx context.Context, run Run, deadline time.Time) error
	// Settle durably consumes a rerun even if cleanup remains pending. Only
	// the first successful settlement returns true for completion accounting.
	Settle(ctx context.Context, run Run, pending bool) (bool, error)
	// Watch may report Arrival only for a new waiting run. Report Immediate
	// for all other changes, including promotions, relists, reconnects, and
	// anything that cannot be classified.
	Watch(ctx context.Context, changed func(Change))
}

// ErrStartUnknown stops further starts in this pass to preserve the limit.
var ErrStartUnknown = errors.New("job start could not be confirmed")

// CleanupBudget bounds each finished-run cleanup or rejected-start revocation.
const CleanupBudget = 3 * time.Second
