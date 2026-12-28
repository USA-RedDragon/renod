package docker

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
	"github.com/USA-RedDragon/renod/internal/job/worker"
	"github.com/USA-RedDragon/renod/internal/queue"
)

func (q *Runner) filter() string { return installationLabel + "=" + q.store.ID() }

func (q *Runner) Watch(ctx context.Context, changed func(job.Change)) {
	var watchers sync.WaitGroup
	watchers.Go(func() { q.Runner.Watch(ctx, changed) })
	defer watchers.Wait()
	wake := func() { changed(job.Immediate) }
	for ctx.Err() == nil {
		err := q.engine.Events(ctx, q.filter(), wake)
		if ctx.Err() != nil {
			return
		}
		slog.Warn("Reconnecting container watch", "error", err)
		wake()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (q *Runner) List(ctx context.Context) ([]job.Run, error) {
	if err := q.checkEngine(ctx); err != nil {
		return nil, err
	}
	runs, err := q.Runner.List(ctx)
	if err != nil {
		return nil, err
	}
	var stalled []string
	kept := runs[:0]
	for _, run := range runs {
		if run.State == queue.Running && run.ID != "" {
			latest, err := q.refresh(ctx, run)
			switch {
			case err != nil:
				stalled = append(stalled, run.Name)
			case latest.ID == "":
				continue
			default:
				run = latest
			}
		}
		kept = append(kept, run)
	}
	if len(stalled) != 0 {
		if err := q.checkEngine(ctx); err != nil {
			return nil, err
		}
	}
	if err := q.collect(ctx); err != nil {
		if checkErr := q.checkEngine(ctx); checkErr != nil {
			return nil, checkErr
		}
		slog.Warn("Container cleanup deferred", "error", err)
	}
	q.warnStalled(stalled)
	return kept, nil
}

func (q *Runner) Finished(ctx context.Context, name string) (job.Run, bool, error) {
	run, err := q.Lookup(ctx, name)
	if err != nil {
		return job.Run{}, false, err
	}
	if run.State == queue.Running {
		if err := q.checkEngine(ctx); err != nil {
			return job.Run{}, false, err
		}
		run, err = q.refresh(ctx, run)
	}
	if err != nil || run.State != queue.Finished || run.Settled {
		return job.Run{}, false, err
	}
	return run, true, nil
}

func (q *Runner) identity(ctx context.Context, t runner.Ticket) (string, error) {
	var data []byte
	err := q.store.WithLock(ctx, func(root *os.Root) error {
		var err error
		data, err = host.Read(root, t.Dir()+"/container")
		return err
	})
	if err != nil {
		return "", err
	}
	if !validID(string(data)) {
		return "", errors.New("invalid stored container identity")
	}
	return string(data), nil
}

func (q *Runner) inspect(ctx context.Context, t runner.Ticket, id string) (Container, error) {
	c, err := q.engine.Inspect(ctx, id)
	if err != nil {
		return Container{}, err
	}
	if !q.owned(t, c) {
		return Container{}, errors.New("foreign container")
	}
	return c, nil
}

func (q *Runner) warnStalled(names []string) {
	q.warnMu.Lock()
	defer q.warnMu.Unlock()
	if len(names) == 0 {
		q.warned = nil
		return
	}
	next := make(map[string]bool, len(names))
	for _, name := range names {
		if !q.warned[name] {
			slog.Warn("Cannot confirm container state; retaining slot and credential", "job", name)
		}
		next[name] = true
	}
	q.warned = next
}

func (q *Runner) refresh(ctx context.Context, run job.Run) (job.Run, error) {
	latest, err := q.observe(ctx, run)
	if err == nil {
		return latest, nil
	}
	// A concurrent observer may have completed or retired this attempt before grant delivery.
	if current, lookupErr := q.Lookup(ctx, run.Name); lookupErr == nil && (current.ID == "" || current.State == queue.Finished) {
		return current, nil
	}
	return job.Run{}, err
}

func (q *Runner) observe(ctx context.Context, run job.Run) (job.Run, error) {
	t, deadline, ok := runner.Attempt(run)
	if !ok {
		return job.Run{}, errors.New("missing container attempt")
	}
	id, err := q.identity(ctx, t)
	if err != nil {
		return job.Run{}, err
	}
	c, err := q.inspect(ctx, t, id)
	if errors.Is(err, ErrNotFound) {
		if err := q.confirmRemoved(ctx, t, id); err != nil {
			return job.Run{}, err
		}
		return q.finish(ctx, t, true, ContainerState{})
	}
	if err != nil {
		return job.Run{}, err
	}
	terminated := false
	if c.State.Running || c.State.Paused {
		if time.Now().Before(deadline) {
			if c.State.Status != "running" && c.State.Status != "paused" {
				return job.Run{}, errors.New("unknown active container state")
			}
			run.StartedAt = c.State.StartedAt
			return run, q.grant(ctx, t)
		}
		c, err = q.terminate(ctx, t, id)
		if err != nil {
			return job.Run{}, err
		}
		terminated = true
	}
	state := c.State
	if state.Status != "exited" && state.Status != "dead" {
		return job.Run{}, errors.New("unknown container state")
	}
	if !terminated && state.confirmedRateLimit(deadline) {
		if err := t.FinishRateLimitedAt(ctx, q.store, state.StartedAt, state.FinishedAt); err != nil {
			return job.Run{}, err
		}
		return q.Lookup(ctx, t.Name)
	}
	failed := state.ExitCode != 0 || state.OOMKilled || state.Dead || state.Status == "dead" || !state.FinishedAt.Before(deadline)
	return q.finish(ctx, t, failed, state)
}

func (s ContainerState) confirmedRateLimit(deadline time.Time) bool {
	return s.ExitCode == worker.RateLimitExitCode && s.Status == "exited" && s.Error == "" &&
		!s.Running && !s.Paused && !s.Restarting && !s.OOMKilled && !s.Dead &&
		!s.StartedAt.IsZero() && !s.FinishedAt.Before(s.StartedAt) && s.FinishedAt.Before(deadline)
}

func (q *Runner) finish(ctx context.Context, t runner.Ticket, failed bool, state ContainerState) (job.Run, error) {
	if err := t.FinishAt(ctx, q.store, failed, state.StartedAt, state.FinishedAt); err != nil {
		return job.Run{}, err
	}
	return q.Lookup(ctx, t.Name)
}

func (q *Runner) Cleanup(ctx context.Context, run job.Run, deadline time.Time) error {
	t, _, ok := runner.Attempt(run)
	if !ok || run.State != queue.Finished {
		return errors.New("missing finished attempt")
	}
	err := q.store.WithLock(ctx, func(root *os.Root) error { return host.Remove(root, t.Dir()+"/scratch") })
	return errors.Join(err, q.Runner.Cleanup(ctx, run, deadline))
}

func (q *Runner) terminate(ctx context.Context, t runner.Ticket, id string) (Container, error) {
	stopErr := q.engine.Stop(ctx, id)
	c, err := q.inspect(ctx, t, id)
	if err != nil {
		return Container{}, errors.Join(stopErr, err)
	}
	if !c.State.Running && !c.State.Paused {
		return c, nil
	}
	killErr := q.engine.Kill(ctx, id)
	c, err = q.inspect(ctx, t, id)
	if err != nil || c.State.Running || c.State.Paused {
		return Container{}, errors.Join(errors.New("container termination unconfirmed"), stopErr, killErr, err)
	}
	return c, nil
}
