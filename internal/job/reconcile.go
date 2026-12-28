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
	var credential vcs.Credential
	err := vcs.ErrNotAccessible
	if q.valid(run.Repository) {
		credential, err = q.credentials.Acquire(ctx, run.Repository)
	}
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
		queuedAt := started.QueuedAt
		if queuedAt.IsZero() {
			queuedAt = run.QueuedAt
		}
		if started.Trigger == queue.TriggerRetry && started.NotBefore.After(queuedAt) {
			queuedAt = started.NotBefore
		}
		observeDuration(q.metrics.QueueWaitDuration, queuedAt, time.Now())
		q.metrics.RunsStarted.WithLabelValues(string(started.Trigger)).Inc()
		slog.Info("Run started", "repository", started.Repository, "job", started.Name, "trigger", started.Trigger)
	}
	return err
}

func (q *Controller) settle(ctx context.Context, run Run, pending bool) error {
	if err := q.lock(ctx); err != nil {
		return err
	}
	defer q.unlock()
	var trigger queue.Trigger
	if q.valid(run.Repository) {
		if run.PendingRerun {
			trigger = run.Rerun
		} else if _, retry := run.NextRetry(); retry {
			trigger = queue.TriggerRetry
		}
	}
	if trigger != "" {
		if _, err := q.runner.Enqueue(ctx, run.Repository, trigger, &run); err != nil {
			return err
		}
	}
	count, err := q.runner.Settle(ctx, run, pending)
	if err == nil && count {
		observeDuration(q.metrics.RunDuration, run.StartedAt, run.FinishedAt)
		result := "success"
		if run.Failed {
			result = "failure"
		}
		q.metrics.RunsFinished.WithLabelValues(result).Inc()
		slog.Info("Run finished", "repository", run.Repository, "job", run.Name, "result", result)
	}
	return err
}

func (q *Controller) settleReruns(ctx context.Context, runs []Run) (bool, error) {
	var errs []error
	changed := false
	for _, run := range runs {
		if run.State != queue.Finished || run.Settled || !run.PendingRerun {
			continue
		}
		latest, ok, err := q.runner.Finished(ctx, run.Name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !ok || latest.ID != run.ID || !latest.PendingRerun {
			continue
		}
		if err := q.settle(ctx, latest, true); err != nil {
			errs = append(errs, err)
		} else {
			changed = true
		}
	}
	return changed, errors.Join(errs...)
}

// Reconcile settles finished runs and starts waiting ones up to the
// concurrency limit. It must not run concurrently with itself or Run.
func (q *Controller) Reconcile(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	work := newCleanups(true)
	defer func() {
		cancel()
		work.workers.Wait()
	}()
	var errs []error
	for {
		_, err := q.reconcile(ctx, work)
		if err != nil {
			errs = append(errs, err)
		}
		if len(work.active) == 0 || errors.Is(err, ErrStartUnknown) {
			return errors.Join(errs...)
		}
		select {
		case <-ctx.Done():
			return errors.Join(append(errs, ctx.Err())...)
		case <-work.ready:
		}
	}
}

func (q *Controller) reconcile(ctx context.Context, work *cleanups) (bool, error) {
	q.nextRun = time.Time{}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	settleErr := work.finish(ctx, q)
	runs, err := q.runner.List(ctx)
	if err != nil {
		return false, errors.Join(settleErr, err)
	}
	work.launch(ctx, q, runs)
	// Consume reruns before dispatch, but retain the predecessor until its
	// credential has been revoked or expired.
	changed, rerunErr := q.settleReruns(ctx, runs)
	if changed {
		if runs, err = q.runner.List(ctx); err != nil {
			return false, errors.Join(settleErr, rerunErr, err)
		}
	}
	full, err := q.dispatch(ctx, runs)
	return full, errors.Join(settleErr, rerunErr, err)
}

func (q *Controller) dispatch(ctx context.Context, runs []Run) (bool, error) {
	values := make([]queue.Entry, len(runs))
	waiting := map[string]bool{}
	pending := 0
	now := time.Now()
	for i, e := range runs {
		values[i] = e.Entry
		if _, retry := e.NextRetry(); retry && q.valid(e.Repository) {
			values[i].PendingRerun = true
		}
		if e.State == queue.Waiting && e.NotBefore.After(now) {
			values[i].State = queue.Finished
			if q.nextRun.IsZero() || e.NotBefore.Before(q.nextRun) {
				q.nextRun = e.NotBefore
			}
		}
		if e.State == queue.Finished && e.CleanupPending {
			pending++
		}
		if e.State == queue.Waiting || (e.State == queue.Finished && !e.Settled) {
			waiting[runs[i].ID] = true
		}
	}
	q.metrics.CredentialReleasesPending.Set(float64(pending))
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

func (q *Controller) wait(ctx context.Context, ready <-chan struct{}, full bool, delay time.Duration) {
	deadline := time.Now().Add(delay)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-q.wake:
		return
	case <-ready:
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
	case <-ready:
	case <-timer.C:
	}
}

// Run watches managed runs for one leader term and reports each pass to done.
func (q *Controller) Run(ctx context.Context, done func(error)) {
	work := newCleanups(false)
	defer work.workers.Wait()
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
		full, err := q.reconcile(ctx, work)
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
		if !q.nextRun.IsZero() {
			delay = min(delay, time.Until(q.nextRun))
		}
		q.wait(ctx, work.ready, full, delay)
	}
}
