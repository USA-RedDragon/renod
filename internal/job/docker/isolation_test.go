//go:build linux

package docker_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/job/runnertest"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
)

func TestConcurrentFinish(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, active := f.start()
	store, err := host.Open(ctx, f.dir, config.RunnerDocker)
	if err != nil {
		t.Fatal(err)
	}
	ticket, _, ok := runner.Attempt(active)
	if !ok {
		t.Fatal("no ticket")
	}
	f.onInspect = func() {
		if err := ticket.Finish(ctx, store, false); err != nil {
			t.Error(err)
		}
	}
	runs, err := f.open(ctx, i).List(ctx)
	if err != nil || len(runs) != 1 || runs[0].State != queue.Finished || runs[0].Failed {
		t.Fatalf("stale grant masked completion: %v", err)
	}
}

func TestRetiredDuringInspect(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, active := f.start()
	r := f.open(ctx, i)
	store, err := host.Open(ctx, f.dir, config.RunnerDocker)
	if err != nil {
		t.Fatal(err)
	}
	ticket, _, ok := runner.Attempt(active)
	if !ok {
		t.Fatal("no ticket")
	}
	f.onInspect = func() {
		if err := ticket.Finish(ctx, store, false); err != nil {
			t.Error(err)
			return
		}
		if err := job.New(r.Runner, i, 1, metrics.New(prometheus.NewRegistry())).Reconcile(ctx); err != nil {
			t.Error(err)
		}
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 0 {
		t.Fatalf("retired job appeared in snapshot: %d %v", len(runs), err)
	}
}

const unknownStatus = "unknown"

func TestUnknownStartState(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	f.hold = func() { f.mu.Lock(); defer f.mu.Unlock(); f.created[0].State.Status = unknownStatus }
	i := new(runnertest.Recorder)
	r := f.open(ctx, i)
	if _, err := r.Enqueue(ctx, "example-org/app", queue.TriggerManual, nil); err != nil {
		t.Fatal(err)
	}
	if err := job.New(r, i, 1, metrics.New(prometheus.NewRegistry())).Reconcile(ctx); err == nil {
		t.Fatal("granted an unconfirmed gate")
	}
	if calls := i.Calls(); len(calls.Acquired) != 1 || len(calls.Discarded) != 1 || calls.Discarded[0] != calls.Acquired[0] {
		t.Fatal("unused credential not discarded")
	}
}

func TestInspectOutage(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, active := f.start()
	r := f.open(t.Context(), i)
	c := f.created[0]
	c.State.Status = unknownStatus
	grant := filepath.Join(c.Mounts[0].Source, "grant")
	if err := os.Remove(grant); err != nil {
		t.Fatal(err)
	}
	runs, err := r.List(t.Context())
	if err != nil || len(runs) != 1 || runs[0].ID != active.ID || runs[0].State != queue.Running {
		t.Fatalf("unknown worker lost slot: %v", err)
	}
	if _, err := os.Stat(grant); !os.IsNotExist(err) {
		t.Fatal("published grant to worker in unknown state")
	}
	f.onInspect = func() { f.offline = true }
	if _, err := r.List(t.Context()); err == nil {
		t.Fatal("masked mid-list daemon outage")
	}
}

func TestDaemonLostAfterInspect(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, _ := f.start()
	f.onInspect = func() { f.offline = true }
	if _, err := f.open(t.Context(), i).List(t.Context()); err == nil {
		t.Fatal("masked daemon outage at collection")
	}
}

func TestContainerIsolation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 2})
	i, active := f.start()
	c := f.created[0]
	path := filepath.Join(c.Mounts[0].Source, "..", "..", "container")
	if data, err := os.ReadFile(path); err != nil || string(data) != c.ID {
		t.Fatal("missing original container identity")
	}
	if err := os.WriteFile(path, []byte("invalid"), 0600); err != nil {
		t.Fatal(err)
	}
	r := f.open(ctx, i)
	controller := job.New(r, i, 2, metrics.New(prometheus.NewRegistry()))
	for _, repo := range []string{"example-org/other", "example-org/next"} {
		if _, err := r.Enqueue(ctx, repo, queue.TriggerManual, nil); err != nil {
			t.Fatal(err)
		}
	}
	for j := 1; j <= 2; j++ {
		if err := controller.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		if len(f.created) != j+1 || len(i.Calls().Released) != j-1 || f.created[0] != c {
			t.Fatal("damaged worker did not hold exactly one slot")
		}
		f.Finish(f.created[j].Config.Labels[runLabel], runnertest.Success)
	}
	if err := controller.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(i.Calls().Released) != 2 || !c.State.Running {
		t.Fatal("blocked healthy completion")
	}
	f.Finish(active.ID, runnertest.Success)
	if err := os.WriteFile(path, []byte(c.ID), 0600); err != nil {
		t.Fatal(err)
	}
	if err := controller.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if len(i.Calls().Released) != 3 || len(f.created) != 3 || f.created[0] != nil {
		t.Fatal("did not settle after repair")
	}
}
