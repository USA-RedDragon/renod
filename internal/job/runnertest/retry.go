package runnertest

import (
	"context"
	"errors"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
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
	var retry job.Run
	for id, run := range runs {
		if id != first {
			retry = run
		}
	}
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

func failedCleanupDoesNotRetry(s *suite) {
	s.enqueue(repository, queue.TriggerManual, queue.Queued)
	s.reconcile()
	id := s.only(queue.Running).ID
	s.Finish(id, RateLimited)
	broken := errors.New("release unavailable")
	s.issuer.OnRelease = func(context.Context, vcs.Credential) error { return broken }
	if err := s.controller.Reconcile(s.t.Context()); !errors.Is(err, broken) {
		s.t.Fatalf("cleanup failure was not reported: %v", err)
	}
	if done := s.only(queue.Finished); !done.Failed || !done.CleanupPending {
		s.t.Fatal("completion did not retain pending cleanup without retrying")
	}
	s.issuer.OnRelease = nil
	s.restart()
	s.reconcile()
	if done := s.only(queue.Finished); !done.Settled {
		s.t.Fatal("retained completion did not settle after successful cleanup")
	}
	s.evidence([]string{id}, []string{id}, nil)
}
