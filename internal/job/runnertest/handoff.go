package runnertest

import (
	"context"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

func supersededPlan(s *suite) {
	ctx := s.t.Context()
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	old := s.runner
	planned := s.only(queue.Waiting)
	s.enqueue(other, queue.TriggerManual, queue.Queued)
	s.open()
	s.list(2)
	credential, err := s.issuer.Acquire(ctx, repository)
	if err != nil {
		s.t.Fatal(err)
	}
	if _, counted, err := old.Start(ctx, planned, credential); err == nil || counted {
		s.t.Fatalf("superseded plan accepted before replacement dispatch: counted=%t err=%v", counted, err)
	}
	s.evidence(nil, nil, nil)
	if calls := s.issuer.Calls(); len(calls.Discarded) != 1 || calls.Discarded[0] != credential {
		s.t.Fatal("superseded plan did not discard its credential")
	}
	s.reconcile()
	s.finishHandoff(planned.ID)
}

func duringAcquire(s *suite) {
	handoff(s, func(entered chan<- struct{}, resume <-chan struct{}) {
		var held sync.Once
		s.issuer.OnAcquire = func(ctx context.Context, repo string) error {
			if repo == repository {
				held.Do(func() {
					close(entered)
					select {
					case <-resume:
					case <-ctx.Done():
					}
				})
			}
			return ctx.Err()
		}
	}, false)
}

func handoff(s *suite, hold func(chan<- struct{}, <-chan struct{}), resumeBeforeDispatch bool) {
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	waiting := s.only(queue.Waiting)
	entered, resume := make(chan struct{}), make(chan struct{})
	hold(entered, resume)
	ctx, cancel := context.WithTimeout(s.t.Context(), 15*time.Second)
	defer cancel()
	old := s.controller
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = old.Reconcile(ctx)
	}()
	join := sync.OnceFunc(func() {
		close(resume)
		select {
		case <-done:
		case <-ctx.Done():
			s.t.Error("stale dispatch did not return")
		}
	})
	defer join()
	select {
	case <-entered:
	case <-done:
		s.t.Fatal("first dispatch missed barrier")
	case <-ctx.Done():
		s.t.Fatal("timed out waiting for first dispatch")
	}
	s.enqueue(other, queue.TriggerManual, queue.Queued)
	s.open()
	if resumeBeforeDispatch {
		// Leave the slot free so a capacity check cannot mask a missing fence.
		runs := s.list(2)
		if runs[waiting.ID].ID != waiting.ID || runs[waiting.ID].State != queue.Waiting {
			s.t.Fatal("unconfirmed launch not returned to the queue")
		}
		join()
		evidence := s.Observe()
		if len(evidence.Starts) != 0 || len(evidence.Exits) != 0 {
			s.t.Fatalf("late launch escaped list fence: starts %v exits %v", evidence.Starts, evidence.Exits)
		}
	}
	if err := s.controller.Reconcile(ctx); err != nil {
		s.t.Fatal(err)
	}
	join()
	if ctx.Err() != nil {
		s.t.Fatal(ctx.Err())
	}
	s.finishHandoff(waiting.ID)
}

func (s *suite) finishHandoff(waitingID string) {
	evidence := s.Observe()
	if len(evidence.Starts) != 1 || len(evidence.Exits) != 0 {
		s.t.Fatalf("handoff with one slot: starts %v exits %v", evidence.Starts, evidence.Exits)
	}
	runs := s.list(2)
	active := runs[evidence.Starts[0]]
	if active.Repository != other || active.State != queue.Running || runs[waitingID].ID != waitingID || runs[waitingID].State != queue.Waiting {
		s.t.Fatal("stale dispatch displaced the urgent worker")
	}
	s.Finish(active.ID, Success)
	s.restart()
	s.reconcile()
	s.reconcile()
	ids := []string{active.ID, waitingID}
	s.evidence(ids, ids[:1], ids[1:])
	s.Finish(waitingID, Success)
	s.reconcile()
	s.evidence(ids, ids, nil)
}
