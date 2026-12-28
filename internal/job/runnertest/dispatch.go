package runnertest

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func independentWriters(s *suite) {
	if _, err := s.controller.Enqueue(s.t.Context(), "example-org/invalid/name", queue.TriggerManual); !errors.Is(err, job.ErrInvalidRepository) {
		s.t.Fatalf("invalid name: %v", err)
	}
	s.list(0)
	type result struct {
		name    string
		outcome queue.Outcome
		err     error
	}
	var results [8]result
	start := make(chan struct{})
	var writers sync.WaitGroup
	ctx, cancel := context.WithTimeout(s.t.Context(), 10*time.Second)
	defer cancel()
	for i := range results {
		c := s.writer()
		writers.Go(func() {
			<-start
			name := repository
			if i%2 == 1 {
				name = strings.ToUpper(name)
			}
			outcome, err := c.Enqueue(ctx, name, queue.TriggerSchedule)
			results[i] = result{name, outcome, err}
		})
	}
	close(start)
	writers.Wait()
	winner := ""
	for _, r := range results {
		if r.err != nil {
			s.t.Fatal(r.err)
		}
		if r.outcome == queue.Queued && winner == "" {
			winner = r.name
			continue
		}
		if r.outcome != queue.AlreadyQueued {
			s.t.Fatalf("unexpected concurrent outcome %q", r.outcome)
		}
	}
	s.restart()
	for _, run := range s.list(1) {
		if winner == "" || run.Repository != winner || run.State != queue.Waiting || run.Trigger != queue.TriggerSchedule {
			s.t.Fatal("independent enqueues lost the winning request")
		}
	}
	s.evidence(nil, nil, nil)
}

func promoteDuringAcquire(s *suite) {
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	id := s.only(queue.Waiting).ID
	s.issuer.OnAcquire = func(ctx context.Context, repo string) error {
		if repo != repository {
			s.t.Fatalf("grant scoped to %s, want %s", repo, repository)
		}
		writer := s.writer()
		for _, trigger := range []queue.Trigger{queue.TriggerWebhook, queue.TriggerManual, queue.TriggerSchedule} {
			if got, err := writer.Enqueue(ctx, strings.ToUpper(repo), trigger); err != nil || got != queue.AlreadyQueued {
				s.t.Fatalf("concurrent promotion: %q, %v", got, err)
			}
		}
		return nil
	}
	s.reconcile()
	active := s.only(queue.Running)
	if active.ID != id || active.Trigger != queue.TriggerWebhook || testutil.ToFloat64(s.metrics.RunsStarted.WithLabelValues(string(queue.TriggerWebhook))) != 1 {
		s.t.Fatal("promotion lost at start or counted under old trigger")
	}
	s.Finish(id, Success)
	s.reconcile()
	s.evidence([]string{id}, []string{id}, nil)
}

func transientFailure(s *suite) {
	s.enqueue(repository, queue.TriggerManual, queue.Queued)
	failed := s.only(queue.Waiting)
	s.enqueue(other, queue.TriggerSchedule, queue.Queued)
	s.issuer.OnAcquire = func(_ context.Context, repo string) error {
		if repo == repository {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	if err := s.controller.Reconcile(s.t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) {
		s.t.Fatalf("transient failure: %v", err)
	}
	runs := s.list(2)
	active := successor(runs, failed.ID)
	if runs[failed.ID].ID == "" || runs[failed.ID].State != queue.Waiting || active.Repository != other || active.State != queue.Running || testutil.ToFloat64(s.metrics.StartFailures) != 1 {
		s.t.Fatal("known failure took a slot or dropped work")
	}
	s.issuer.OnAcquire = nil
	s.Finish(active.ID, Success)
	s.reconcile()
	s.evidence([]string{active.ID}, []string{active.ID}, nil)
	s.restart()
	s.reconcile()
	ids := []string{active.ID, failed.ID}
	s.evidence(ids, ids[:1], ids[1:])
	s.Finish(failed.ID, Failure)
	s.reconcile()
	s.reconcile()
	s.evidence(ids, ids, nil)
}

// Tie urgent timestamps in the snapshot, preserving the backend's input order.
type tiedSnapshot struct {
	job.Runner
	order  []string
	queued map[string]time.Time
}

func (r *tiedSnapshot) List(ctx context.Context) ([]job.Run, error) {
	runs, err := r.Runner.List(ctx)
	if err != nil {
		return nil, err
	}
	if len(r.order) == 0 {
		r.queued = make(map[string]time.Time)
		at := time.Now()
		for i := range runs {
			if runs[i].Trigger != queue.TriggerSchedule {
				r.queued[runs[i].ID] = runs[i].QueuedAt
				runs[i].QueuedAt = at
				r.order = append(r.order, runs[i].ID)
			}
		}
	}
	return runs, nil
}

func (r *tiedSnapshot) Start(ctx context.Context, run job.Run, credential vcs.Credential) (job.Run, bool, error) {
	if at, ok := r.queued[run.ID]; ok {
		run.QueuedAt = at
	}
	return r.Runner.Start(ctx, run, credential)
}

func priority(s *suite) {
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	waiting := s.only(queue.Waiting)
	s.enqueue(other, queue.TriggerWebhook, queue.Queued)
	s.enqueue("example-org/urgent", queue.TriggerManual, queue.Queued)
	tied := &tiedSnapshot{Runner: s.runner}
	s.controller = s.newController(tied)
	s.reconcile()
	s.reconcile()
	ids := tied.order
	if len(ids) != 2 {
		s.t.Fatal("expected two urgent waiters")
	}
	s.evidence(ids, nil, ids)
	s.Finish(ids[0], Success)
	s.reconcile()
	ids = append(ids, waiting.ID)
	s.evidence(ids, ids[:1], ids[1:])
	for _, id := range ids[1:] {
		s.Finish(id, Success)
		s.reconcile()
	}
	s.evidence(ids, ids, nil)
}
