package runnertest

import (
	"context"
	"errors"
	"io"
	"slices"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func conditionalDrop(s *suite) {
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	old := s.only(queue.Waiting)
	s.enqueue(repository, queue.TriggerWebhook, queue.AlreadyQueued)
	_ = s.runner.Drop(s.t.Context(), old)
	promoted := s.only(queue.Waiting)
	if promoted.ID != old.ID || promoted.Trigger != queue.TriggerWebhook {
		s.t.Fatal("stale drop changed promoted run")
	}
	if err := s.runner.Drop(s.t.Context(), promoted); err != nil {
		s.t.Fatal(err)
	}
	s.enqueue(repository, queue.TriggerManual, queue.Queued)
	_ = s.runner.Drop(s.t.Context(), promoted)
	if s.only(queue.Waiting).ID == old.ID {
		s.t.Fatal("run ID reused")
	}
	s.issuer.OnAcquire = func(context.Context, string) error { return vcs.ErrNotAccessible }
	s.reconcile()
	s.list(0)
	if testutil.ToFloat64(s.metrics.StartFailures) != 0 {
		s.t.Fatal("inaccessible repository counted as start failure")
	}
	s.evidence(nil, nil, nil)
}

type lostResponse struct{ job.Runner }

func (r lostResponse) Start(ctx context.Context, run job.Run, credential vcs.Credential) (job.Run, bool, error) {
	if _, _, err := r.Runner.Start(ctx, run, credential); err != nil {
		return job.Run{}, false, err
	}
	return job.Run{}, false, job.ErrStartUnknown
}

func unknownStart(s *suite) {
	s.enqueue(repository, queue.TriggerManual, queue.Queued)
	first := s.only(queue.Waiting).ID
	s.enqueue(other, queue.TriggerSchedule, queue.Queued)
	c := s.newController(lostResponse{s.runner})
	if err := c.Reconcile(s.t.Context()); !errors.Is(err, job.ErrStartUnknown) {
		s.t.Fatalf("unknown start: %v", err)
	}
	if testutil.ToFloat64(s.metrics.RunsStarted.WithLabelValues(string(queue.TriggerManual))) != 0 {
		s.t.Fatal("unconfirmed start counted")
	}
	s.evidence([]string{first}, nil, []string{first})
	calls := s.issuer.Calls()
	if len(calls.Acquired) != 1 || len(calls.Released) != 0 || len(calls.Discarded) != 0 {
		s.t.Fatal("continued dispatch or revoked an ambiguous start")
	}
	s.restart()
	s.reconcile()
	s.reconcile()
	second := successor(s.list(2), first)
	ids := []string{first, second.ID}
	s.evidence(ids, nil, ids)
	if second.Repository != other || second.State != queue.Running {
		s.t.Fatal("did not fill remaining slot")
	}
	for _, id := range ids {
		s.Finish(id, Success)
		s.reconcile()
	}
	s.evidence(ids, ids, nil)
	if calls := s.issuer.Calls(); len(calls.Acquired) != 2 || !slices.Equal(calls.Acquired, calls.Released) || len(calls.Discarded) != 0 {
		s.t.Fatal("ambiguous start credential lost or replaced")
	}
}

func successor(runs map[string]job.Run, first string) job.Run {
	for id, run := range runs {
		if id != first {
			return run
		}
	}
	panic("missing second run")
}

func (s *suite) requestRerun() job.Run {
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	s.reconcile()
	first := s.only(queue.Running)
	s.enqueue(repository, queue.TriggerManual, queue.Rerun)
	s.enqueue(repository, queue.TriggerWebhook, queue.Rerun)
	s.enqueue(repository, queue.TriggerSchedule, queue.AlreadyRunning)
	s.restart()
	s.Finish(first.ID, Failure)
	terminal := s.only(queue.Finished)
	if terminal.ID != first.ID || !terminal.Failed || !terminal.PendingRerun || terminal.Rerun != queue.TriggerWebhook {
		s.t.Fatal("lost latest rerun on failed predecessor")
	}
	return terminal
}

type interrupted struct{ job.Runner }

func (interrupted) Settle(context.Context, job.Run, bool) (bool, error) {
	return false, io.ErrUnexpectedEOF
}

func (s *suite) expectFailures(want float64) {
	s.t.Helper()
	if got := testutil.ToFloat64(s.metrics.RunsFinished.WithLabelValues("failure")); got != want {
		s.t.Fatalf("counted %v failed runs; want %v", got, want)
	}
}

func interruptedSettlement(s *suite) {
	first := s.requestRerun()
	c := s.newController(interrupted{s.runner})
	if err := c.Reconcile(s.t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) {
		s.t.Fatalf("interrupted settlement: %v", err)
	}
	s.expectFailures(0)
	runs := s.list(2)
	next := successor(runs, first.ID)
	if !runs[first.ID].PendingRerun || next.State != queue.Waiting || next.Trigger != queue.TriggerWebhook {
		s.t.Fatal("successor lost or started before settlement")
	}
	s.evidence([]string{first.ID}, []string{first.ID}, nil)
	s.restart()
	s.reconcile()
	s.reconcile()
	s.expectFailures(1)
	if s.list(2)[next.ID].State != queue.Running {
		s.t.Fatal("replaced or blocked successor")
	}
	s.finishRerun(first, next.ID)
}

func cleanupPending(s *suite) {
	first := s.requestRerun()
	s.issuer.OnRelease = func(context.Context, vcs.Credential) error { return io.ErrUnexpectedEOF }
	if err := s.controller.Reconcile(s.t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) {
		s.t.Fatalf("failed cleanup: %v", err)
	}
	s.reconcile()
	runs := s.list(2)
	s.expectFailures(1)
	old := runs[first.ID]
	if !old.CleanupPending || old.Settled || old.PendingRerun {
		s.t.Fatal("cleanup did not consume rerun independently")
	}
	next := successor(runs, first.ID)
	if next.State != queue.Running || next.Trigger != queue.TriggerWebhook {
		s.t.Fatal("failed cleanup blocked successor")
	}
	ids := []string{first.ID, next.ID}
	s.evidence(ids, ids[:1], ids)
	if calls := s.issuer.Calls(); len(calls.Acquired) != 2 || len(calls.Released) != 1 || calls.Released[0] != calls.Acquired[0] {
		s.t.Fatal("unexpected retry or wrong credential")
	}
	s.issuer.OnRelease = nil
	s.restart()
	s.reconcile()
	s.reconcile()
	s.expectFailures(0)
	s.evidence(ids, ids[:1], ids[1:])
	if calls := s.issuer.Calls(); len(calls.Released) != 2 || calls.Released[1] != calls.Released[0] {
		s.t.Fatal("cleanup did not retry original credential")
	}
	s.finishRerun(first, next.ID)
}

func (s *suite) finishRerun(first job.Run, next string) {
	if _, err := s.runner.Enqueue(s.t.Context(), first.Repository, first.Rerun, &first); err != nil {
		s.t.Fatal(err)
	}
	successor := s.list(2)[next]
	if successor.Rerun != "" {
		s.t.Fatal("stale predecessor marked successor for another rerun")
	}
	s.Finish(next, Success)
	s.restart()
	s.reconcile()
	s.reconcile()
	runs := s.list(2)
	if !runs[first.ID].Settled || !runs[next].Settled || !runs[first.ID].Failed || runs[next].Failed {
		s.t.Fatal("incorrect settled history")
	}
	ids := []string{first.ID, next}
	s.evidence(ids, ids, nil)
}
