package job

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	startBackoff = time.Minute
	arrivalBatch = time.Second
)

func (q *Controller) start(ctx context.Context, run Run) error {
	credential, err := q.credentials.Acquire(ctx, run.Repository)
	if errors.Is(err, vcs.ErrNotAccessible) {
		if dropErr := q.runner.Drop(ctx, run); dropErr != nil {
			return dropErr
		}
		slog.Warn("Dropped a run: the repository is no longer accessible", "repository", run.Repository)
		return err
	}
	if err != nil {
		return fmt.Errorf("create the token of %s: %w", run.Repository, err)
	}
	started, count, err := q.runner.Start(ctx, run, credential)
	if err == nil && count {
		q.metrics.RunsStarted.WithLabelValues(string(started.Trigger)).Inc()
		slog.Info("Run started", "repository", started.Repository, "job", started.Name, "trigger", started.Trigger)
	}
	return err
}

func (q *Controller) settle(ctx context.Context, name string, deadline time.Time) error {
	run, ok, err := q.runner.Finished(ctx, name)
	if err != nil || !ok {
		return err
	}
	cleanupErr := q.runner.Cleanup(ctx, run, deadline)
	if cleanupErr != nil {
		q.retryAt[run.ID] = time.Now().Add(startBackoff)
		if run.CleanupPending {
			return cleanupErr
		}
	}
	if err := q.lock(ctx); err != nil {
		return err
	}
	defer q.unlock()
	if run.PendingRerun {
		if _, err := q.runner.Enqueue(ctx, run.Repository, run.Rerun, &run); err != nil {
			return errors.Join(cleanupErr, err)
		}
	}
	count, err := q.runner.Settle(ctx, run, cleanupErr != nil)
	if err == nil && count {
		result := "success"
		if run.Failed {
			result = "failure"
		}
		q.metrics.RunsFinished.WithLabelValues(result).Inc()
		slog.Info("Run finished", "repository", run.Repository, "job", run.Name, "result", result)
	}
	return errors.Join(cleanupErr, err)
}

// Reconcile settles finished runs and starts waiting ones up to the
// concurrency limit. It must not run concurrently with itself.
func (q *Controller) Reconcile(ctx context.Context) error {
	_, err := q.reconcile(ctx)
	return err
}

func (q *Controller) reconcile(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	runs, err := q.runner.List(ctx)
	if err != nil {
		return false, err
	}
	var errs []error
	settled := false
	deadline := time.Now().Add(CleanupBudget)
	for i := range runs {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if runs[i].State == queue.Finished && !runs[i].Settled && !time.Now().Before(q.retryAt[runs[i].ID]) {
			errs = append(errs, q.settle(ctx, runs[i].Name, deadline))
			settled = true
		}
	}
	if settled {
		if runs, err = q.runner.List(ctx); err != nil {
			return false, errors.Join(append(errs, err)...)
		}
	}

	full, err := q.dispatch(ctx, runs)
	return full, errors.Join(append(errs, err)...)
}

func (q *Controller) dispatch(ctx context.Context, runs []Run) (bool, error) {
	values := make([]queue.Entry, len(runs))
	waiting := map[string]bool{}
	for i, e := range runs {
		values[i] = e.Entry
		if e.State == queue.Waiting || (e.State == queue.Finished && e.CleanupPending) {
			waiting[runs[i].ID] = true
		}
	}
	for id := range q.retryAt {
		if !waiting[id] {
			delete(q.retryAt, id)
		}
	}
	var errs []error
	plan := queue.NewPlan(values, q.concurrency)
	for i, ok := plan.Next(); ok; i, ok = plan.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		run := runs[i]
		if time.Now().Before(q.retryAt[run.ID]) {
			continue
		}
		err := q.start(ctx, run)
		if errors.Is(err, vcs.ErrNotAccessible) {
			plan.Dropped()
			continue
		}
		if err != nil {
			q.metrics.StartFailures.Inc()
			q.retryAt[run.ID] = time.Now().Add(startBackoff)
			errs = append(errs, err)
			if errors.Is(err, ErrStartUnknown) {
				break
			}
			continue
		}
		plan.Started(i)
	}
	q.metrics.Queued.Set(float64(plan.Waiting()))
	q.metrics.Running.Set(float64(plan.Running()))
	return plan.Running() >= q.concurrency, errors.Join(append(errs, ctx.Err())...)
}

func (q *Controller) wait(ctx context.Context, full bool, delay time.Duration) {
	deadline := time.Now().Add(delay)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-q.wake:
		return
	case <-timer.C:
		return
	case <-q.arrivals:
		if !full {
			return
		}
	}

	timer.Reset(min(arrivalBatch, time.Until(deadline)))
	select {
	case <-ctx.Done():
	case <-q.wake:
	case <-timer.C:
	}
}

// Run watches managed runs for one leader term and reports each pass to done.
func (q *Controller) Run(ctx context.Context, done func(error)) {
	var workers sync.WaitGroup
	workers.Go(func() { q.runner.Watch(ctx, q.signal) })
	defer workers.Wait()

	for ctx.Err() == nil {
		// A fresh snapshot includes changes reported before it is read.
		select {
		case <-q.arrivals:
		default:
		}
		started := time.Now()
		full, err := q.reconcile(ctx)
		if ctx.Err() != nil {
			return
		}
		done(err)
		delay := 5 * time.Minute
		if err != nil {
			delay = min(delay, startBackoff)
		}
		for _, at := range q.retryAt {
			if at.After(started) {
				delay = min(delay, time.Until(at))
			}
		}
		q.wait(ctx, full, delay)
	}
}
