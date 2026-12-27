package job_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
)

type delayedCleanup struct {
	*memory
	mu           sync.Mutex
	calls        map[string]int
	active, peak int
	delay        func(job.Run) time.Duration
}

func finishedRuns(count int) *delayedCleanup {
	m := &delayedCleanup{memory: &memory{}, calls: make(map[string]int)}
	for i := range count {
		id := strconv.Itoa(i)
		repo := "example-org/finished-" + id
		m.runs = append(m.runs, job.Run{ID: id, Name: id, Repository: repo, Entry: queue.Entry{Key: repo, State: queue.Finished}})
	}
	return m
}

func (m *delayedCleanup) Enqueue(ctx context.Context, repo string, trigger queue.Trigger, previous *job.Run) (queue.Outcome, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.memory.Enqueue(ctx, repo, trigger, previous)
}

func (m *delayedCleanup) Start(ctx context.Context, r job.Run, cred vcs.Credential) (job.Run, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.memory.Start(ctx, r, cred)
}

func (m *delayedCleanup) Settle(ctx context.Context, r job.Run, pending bool) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.memory.Settle(ctx, r, pending)
}

func (m *delayedCleanup) snapshot() ([]job.Run, []string, map[string]int, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.runs), slices.Clone(m.attempts), maps.Clone(m.calls), m.active
}

func (m *delayedCleanup) Cleanup(ctx context.Context, run job.Run, deadline time.Time) error {
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	m.calls[run.ID]++
	m.active++
	m.peak = max(m.peak, m.active)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.active--
		m.mu.Unlock()
	}()
	timer := time.NewTimer(m.delay(run))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func startCleanupTerm(t *testing.T, m *delayedCleanup, limit int) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	joined := make(chan struct{})
	controller := job.New(m, m, limit, metrics.New(prometheus.NewRegistry()))
	go func() {
		defer close(joined)
		controller.Run(ctx, func(error) {})
	}()
	return cancel, joined
}

func TestStuckCleanupDoesNotBlockOtherRuns(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const finished, waiting = 21, "example-org/waiting"
		m := finishedRuns(finished)
		m.runs[finished-1].PendingRerun = true
		m.runs[finished-1].Rerun = queue.TriggerManual
		rerun := m.runs[finished-1].Repository
		m.delay = func(run job.Run) time.Duration {
			if run.ID == "0" {
				return time.Hour
			}
			return 10 * time.Millisecond
		}
		_, _ = m.Enqueue(t.Context(), waiting, queue.TriggerManual, nil)
		cancel, joined := startCleanupTerm(t, m, 2)
		defer func() { cancel(); <-joined }()
		synctest.Wait()
		runs, starts, _, active := m.snapshot()
		if !slices.Equal(starts, []string{waiting, rerun}) || runs[finished-1].PendingRerun || active != 8 {
			t.Fatalf("start waited for credential cleanup or started before consuming rerun: %v", starts)
		}
		m.changed(job.Immediate)
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		runs, starts, calls, active := m.snapshot()
		for _, run := range runs[1:finished] {
			if !run.Settled || calls[run.ID] != 1 {
				t.Fatalf("healthy run %s held behind stuck cleanup", run.ID)
			}
		}
		if active != 1 || runs[0].Settled || calls["0"] != 1 || len(starts) != 2 {
			t.Fatalf("stuck cleanup or unrelated rerun state: active=%d calls=%v starts=%v", active, calls, starts)
		}
	})
}

func TestSlowCleanupsEachGetAnAttempt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const finished = 21
		m := finishedRuns(finished)
		m.delay = func(job.Run) time.Duration { return time.Hour }
		controller := job.New(m, m, 2, metrics.New(prometheus.NewRegistry()))
		start := time.Now()
		if err := controller.Reconcile(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("slow cleanup result: %v", err)
		}
		if elapsed := time.Since(start); len(m.calls) != finished || m.peak != 8 || elapsed != 3*job.CleanupBudget {
			t.Fatalf("got %d attempts, peak %d, elapsed %s", len(m.calls), m.peak, elapsed)
		}
		for _, run := range m.runs {
			if run.Settled || !run.CleanupPending || m.calls[run.ID] != 1 {
				t.Fatalf("lost pending cleanup: %+v", run)
			}
		}
	})
}

func TestCleanupTermJoinsBeforeTakeover(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := finishedRuns(1)
		m.runs[0].PendingRerun = true
		m.runs[0].Rerun = queue.TriggerManual
		m.delay = func(job.Run) time.Duration { return time.Hour }
		cancel, joined := startCleanupTerm(t, m, 1)
		synctest.Wait()
		runs, starts, _, active := m.snapshot()
		if active != 1 || !runs[0].CleanupPending || len(starts) != 1 {
			cancel()
			t.Fatal("no active credential cleanup or rerun before interrupt")
		}
		cancel()
		<-joined
		runs, _, _, active = m.snapshot()
		if active != 0 || runs[0].Settled || !runs[0].CleanupPending {
			t.Fatalf("old leader lost pending work or left a cleanup running: %+v", runs)
		}
		m.delay = func(job.Run) time.Duration { return time.Millisecond }
		cancel, joined = startCleanupTerm(t, m, 1)
		defer func() { cancel(); <-joined }()
		time.Sleep(time.Millisecond)
		synctest.Wait()
		runs, starts, calls, active := m.snapshot()
		if calls["0"] != 2 || !runs[0].Settled || len(runs) != 2 || len(starts) != 1 || active != 0 {
			t.Fatalf("new leader lost cleanup or duplicated rerun: calls=%v runs=%+v", calls, runs)
		}
	})
}
