//go:build linux

package docker_test

import (
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/runnertest"
)

func TestContainerTimestamps(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, active := f.start()
	start := time.Now().UTC().Add(-time.Hour)
	end := start.Add(37 * time.Second)
	f.created[0].State.StartedAt = start
	live, err := f.Open(i).List(t.Context())
	if err != nil || len(live) != 1 || !live[0].StartedAt.Equal(start) || !live[0].FinishedAt.IsZero() {
		t.Errorf("missing live container start: %v", err)
	}
	f.Finish(active.ID, runnertest.Success)
	f.created[0].State.StartedAt = start
	f.created[0].State.FinishedAt = end
	finished, ok, err := f.Open(i).Finished(t.Context(), active.Name)
	if err != nil || !ok || !finished.StartedAt.Equal(start) || !finished.FinishedAt.Equal(end) {
		t.Fatalf("got container lifetime %v to %v: %v", finished.StartedAt, finished.FinishedAt, err)
	}
	f.created[0] = nil
	stored, ok, err := f.Open(i).Finished(t.Context(), active.Name)
	if err != nil || !ok || !stored.StartedAt.Equal(start) || !stored.FinishedAt.Equal(end) {
		t.Fatalf("lost engine timestamps after restart: %v", err)
	}
}

func TestRemovedContainerHasNoExitTime(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, active := f.start()
	f.created[0] = nil
	finished, ok, err := f.Open(i).Finished(t.Context(), active.Name)
	if err != nil || !ok || !finished.Failed || !finished.FinishedAt.IsZero() {
		t.Fatalf("removed container exit time %v: %v", finished.FinishedAt, err)
	}
}
