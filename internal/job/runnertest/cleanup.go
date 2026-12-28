package runnertest

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

type observedLaunch struct {
	job.Runner
	started chan string
}

func (r observedLaunch) Start(ctx context.Context, run job.Run, c vcs.Credential) (job.Run, bool, error) {
	result, count, err := r.Runner.Start(ctx, run, c)
	if count && err == nil {
		r.started <- result.ID
	}
	return result, count, err
}

func parallelCleanup(s *suite) {
	for i := range s.limit {
		s.enqueue(fmt.Sprintf("example-org/worker-%d", i), queue.TriggerManual, queue.Queued)
	}
	s.reconcile()
	for id := range s.list(s.limit) {
		s.Finish(id, Success)
	}
	s.enqueue(other, queue.TriggerManual, queue.Queued)
	entered := make(chan struct{}, s.limit)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	s.issuer.OnRelease = func(ctx context.Context, _ vcs.Credential) error {
		select {
		case entered <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	started := make(chan string, 1)
	q := s.newController(observedLaunch{s.runner, started})
	ctx, cancel := context.WithTimeout(s.t.Context(), 15*time.Second)
	defer cancel()
	done := make(chan struct{})
	var err error
	go func() { defer close(done); err = q.Reconcile(ctx) }()
	defer func() { unblock(); cancel(); <-done }()
	var id string
	for n := 0; n < s.limit || id == ""; {
		select {
		case <-entered:
			n++
		case id = <-started:
		case <-done:
			s.t.Fatalf("returned before releases: %v", err)
		case <-ctx.Done():
			s.t.Fatalf("%d releases, next started %t", n, id != "")
		}
	}
	unblock()
	<-done
	if err != nil {
		s.t.Fatal(err)
	}
	if got := s.Observe(); len(got.Owners) != 1 || got.Owners[0] != id || len(s.issuer.Calls().Released) != s.limit {
		s.t.Fatal("release ownership mismatch")
	}
	s.Finish(id, Success)
	s.reconcile()
}
