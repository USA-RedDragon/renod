//go:build linux || darwin

package local_test

import (
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/runnertest"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

func TestProcessTimestamps(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f, ok := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1}).(*fixture)
	if !ok {
		t.Fatal("expected local fixture")
	}
	r := f.Open(nil)
	if _, err := r.Enqueue(ctx, "example-org/app", queue.TriggerManual, nil); err != nil {
		t.Fatal(err)
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 1 {
		t.Fatalf("missing waiting run: %v", err)
	}
	before := time.Now()
	active, ok, err := r.Start(ctx, runs[0], vcs.Credential{Value: "example-token"})
	if err != nil || !ok {
		t.Fatalf("launch failed: %v", err)
	}
	reader := f.Open(nil)
	var started time.Time
	f.until(func() bool {
		live, err := reader.List(ctx)
		if err != nil || len(live) != 1 || !live[0].FinishedAt.IsZero() {
			t.Fatalf("invalid live run: %v", err)
		}
		started = live[0].StartedAt
		return !started.IsZero()
	})
	release := time.Now()
	f.Finish(active.ID, runnertest.Failure)
	after := time.Now()
	finished, ok, err := f.Open(nil).Finished(ctx, active.Name)
	if err != nil || !ok || !finished.Failed {
		t.Fatalf("missing failed worker: %v", err)
	}
	if !finished.StartedAt.Equal(started) || finished.StartedAt.Before(before) || finished.StartedAt.After(release) || finished.FinishedAt.Before(release) || finished.FinishedAt.After(after) {
		t.Fatalf("worker lifetime %v to %v outside launch %v, release %v, completion %v", finished.StartedAt, finished.FinishedAt, before, release, after)
	}
}
