package runnertest

import (
	"context"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

func watchChanges(s *suite) {
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	ctx, cancel := context.WithTimeout(s.t.Context(), 10*time.Second)
	changes := make(chan job.Change, 32)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runner.Watch(ctx, func(change job.Change) {
			select {
			case changes <- change:
			case <-ctx.Done():
			}
		})
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			s.t.Error("watch not joined after cancellation")
		}
	}()
	expect := func(edge string, arrival bool) {
		s.t.Helper()
		select {
		case change := <-changes:
			if change != job.Immediate && (!arrival || change != job.Arrival) {
				s.t.Fatalf("%s reported change %d; want immediate", edge, change)
			}
		case <-done:
			s.t.Fatalf("watch stopped before %s", edge)
		case <-ctx.Done():
			s.t.Fatalf("watch did not report %s", edge)
		}
	}
	expect("initial rescan", false)
	s.enqueue(repository, queue.TriggerManual, queue.AlreadyQueued)
	expect("promotion", false)
	if err := s.runner.Drop(ctx, s.only(queue.Waiting)); err != nil {
		s.t.Fatal(err)
	}
	expect("deletion", false)
	s.enqueue(repository, queue.TriggerSchedule, queue.Queued)
	expect("new waiter", true)
	s.reconcile()
	expect("start", false)
	id := s.only(queue.Running).ID
	s.Finish(id, Success)
	expect("completion", false)
	s.reconcile()
	expect("settlement", false)
}
