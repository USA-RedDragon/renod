package runnertest

import (
	"context"
	"errors"
	"time"

	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/USA-RedDragon/renod/internal/vcs"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func noRetry(s *suite) {
	s.enqueue(repository, queue.TriggerManual, queue.Queued)
	s.reconcile()
	id := s.only(queue.Running).ID
	s.Finish(id, RateLimited)
	s.reconcile()
	if done := s.only(queue.Finished); done.ID != id || !done.Failed || done.Retryable || !done.Settled {
		s.t.Fatal("a rate-limit-shaped exit without opt-in was not an ordinary failure")
	}
	s.evidence([]string{id}, []string{id}, nil)
}

func retryAndPromote(s *suite) {
	s.enqueue(repository, queue.TriggerManual, queue.Queued)
	s.reconcile()
	first := s.only(queue.Running).ID
	s.Finish(first, RateLimited)
	s.reconcile()
	runs := s.list(2)
	retry := successor(runs, first)
	if !runs[first].Failed || !runs[first].Settled || retry.State != queue.Waiting || retry.Trigger != queue.TriggerRetry || retry.RetryCount != 1 || !retry.NotBefore.After(time.Now()) {
		s.t.Fatalf("completion or durable retry missing: %v", runs)
	}
	if count := testutil.ToFloat64(s.metrics.RunsFinished.WithLabelValues("failure")); count != 1 {
		s.t.Fatalf("original attempt recorded %v failures, want 1", count)
	}
	s.restart()
	s.reconcile()
	waiting := s.list(2)[retry.ID]
	if waiting.State != queue.Waiting || !waiting.NotBefore.Equal(retry.NotBefore) || waiting.RetryCount != retry.RetryCount {
		s.t.Fatal("restart changed the waiting retry")
	}
	if testutil.ToFloat64(s.metrics.Queued) != 0 || testutil.ToFloat64(s.metrics.Running) != 0 || len(s.issuer.Calls().Acquired) != 1 {
		s.t.Fatal("cooling retry held a slot, a token, or an eligible queue position")
	}
	s.evidence([]string{first}, []string{first}, nil)
	s.enqueue(repository, queue.TriggerWebhook, queue.AlreadyQueued)
	s.reconcile()
	started := s.list(2)[retry.ID]
	if started.State != queue.Running || started.Trigger != queue.TriggerWebhook || started.RetryCount != 0 || !started.NotBefore.IsZero() {
		s.t.Fatalf("webhook did not replace the waiting retry in place: %+v", started)
	}
	s.Finish(started.ID, Success)
	s.reconcile()
	s.evidence([]string{first, started.ID}, []string{first, started.ID}, nil)
}

func retryWithPendingCleanup(s *suite) {
	s.enqueue(repository, queue.TriggerManual, queue.Queued)
	s.reconcile()
	id := s.only(queue.Running).ID
	s.Finish(id, RateLimited)
	broken := errors.New("release unavailable")
	s.issuer.OnRelease = func(context.Context, vcs.Credential) error { return broken }
	if err := s.controller.Reconcile(s.t.Context()); !errors.Is(err, broken) {
		s.t.Fatalf("cleanup failure was not reported: %v", err)
	}
	runs := s.list(2)
	done := runs[id]
	retry := successor(runs, id)
	if done.State != queue.Finished || !done.Failed || !done.CleanupPending || done.Settled || retry.State != queue.Waiting || retry.Trigger != queue.TriggerRetry || !retry.NotBefore.After(time.Now()) {
		s.t.Fatal("rate limit did not retain pending cleanup and a delayed retry")
	}
	calls := s.issuer.Calls()
	if len(calls.Acquired) != 1 || len(calls.Released) != 1 || calls.Acquired[0] != calls.Released[0] {
		s.t.Fatal("retry obtained a credential before starting")
	}
	s.evidence([]string{id}, []string{id}, []string{id})
	s.restart()
	if err := s.controller.Reconcile(s.t.Context()); !errors.Is(err, broken) {
		s.t.Fatalf("restart did not retry pending cleanup: %v", err)
	}
	if waiting := s.list(2)[retry.ID]; waiting.State != queue.Waiting || !waiting.NotBefore.Equal(retry.NotBefore) || waiting.RetryCount != 1 {
		s.t.Fatal("restart lost or duplicated the delayed retry")
	}
	if testutil.ToFloat64(s.metrics.Queued) != 0 || testutil.ToFloat64(s.metrics.Running) != 0 || len(s.issuer.Calls().Acquired) != 1 {
		s.t.Fatal("pending cleanup took a retry slot or token")
	}
	s.enqueue(repository, queue.TriggerManual, queue.AlreadyQueued)
	if err := s.controller.Reconcile(s.t.Context()); err != nil && !errors.Is(err, broken) {
		s.t.Fatalf("promotion during pending cleanup: %v", err)
	}
	started := s.list(2)[retry.ID]
	if started.State != queue.Running || started.Trigger != queue.TriggerManual || started.RetryCount != 0 || !started.NotBefore.IsZero() {
		s.t.Fatal("explicit rerun did not promote the delayed retry")
	}
	calls = s.issuer.Calls()
	if len(calls.Acquired) != 2 || calls.Acquired[0] == calls.Acquired[1] {
		s.t.Fatal("explicit rerun did not acquire its own credential")
	}
	s.evidence([]string{id, retry.ID}, []string{id}, []string{id, retry.ID})
	s.issuer.OnRelease = nil
	s.restart()
	s.reconcile()
	runs = s.list(2)
	if !runs[id].Settled || runs[retry.ID].ID != retry.ID || runs[retry.ID].State != queue.Running {
		s.t.Fatal("cleanup did not settle the original while preserving the successor")
	}
	s.Finish(retry.ID, Success)
	s.reconcile()
	s.list(2)
	s.evidence([]string{id, retry.ID}, []string{id, retry.ID}, nil)
}
