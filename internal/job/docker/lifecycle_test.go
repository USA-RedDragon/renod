//go:build linux

package docker_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/docker"
	"github.com/USA-RedDragon/renod/internal/job/runnertest"
	"github.com/USA-RedDragon/renod/internal/job/worker"
	"github.com/USA-RedDragon/renod/internal/metrics"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
)

func (f *fixture) start() (*runnertest.Recorder, job.Run) {
	f.t.Helper()
	i := new(runnertest.Recorder)
	r := f.open(f.t.Context(), i)
	if _, err := r.Enqueue(f.t.Context(), "example-org/app", queue.TriggerManual, nil); err != nil {
		f.t.Fatal(err)
	}
	f.reconcile(i)
	runs, err := r.List(f.t.Context())
	if err != nil || len(runs) != 1 {
		f.t.Fatalf("missing run: %v", err)
	}
	return i, runs[0]
}
func (f *fixture) reconcile(i *runnertest.Recorder) {
	f.t.Helper()
	controller := job.New(f.open(f.t.Context(), i), i, 1, metrics.New(prometheus.NewRegistry()))
	if err := controller.Reconcile(f.t.Context()); err != nil {
		f.t.Fatal(err)
	}
}

func TestAdopt(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1, TTL: time.Hour})
	f.loseStart = true
	i, active := f.start()
	if active.State != queue.Running || len(f.created) != 1 {
		t.Fatal("missing adopted worker")
	}
	c := f.created[0]
	if c.Config.User != "12021:0" || !c.HostConfig.ReadonlyRootfs || c.HostConfig.Privileged || !slices.Contains(c.HostConfig.CapDrop, "ALL") || !slices.Contains(c.HostConfig.SecurityOpt, "no-new-privileges:true") || c.HostConfig.NetworkMode != f.cfg.Network || len(c.Mounts) != 1 || c.Mounts[0].RW || c.HostConfig.Memory != f.cfg.MemoryBytes() || c.HostConfig.CPUQuota != 50000 || c.HostConfig.PidsLimit != 32 {
		t.Fatal("unsafe launch")
	}
	metadata, err := json.Marshal(c)
	if err != nil || bytes.Contains(metadata, []byte(i.Calls().Acquired[0].Value)) {
		t.Fatal("credential in engine metadata")
	}
	delivery := c.Mounts[0].Source
	data, err := os.ReadFile(filepath.Join(delivery, "grant"))
	if err != nil || !bytes.Contains(data, []byte(i.Calls().Acquired[0].Value)) {
		t.Fatal("missing private grant")
	}
	f.offline = true
	if err := f.Check(t.Context()); err == nil {
		t.Fatal("ready without daemon")
	}
	if _, err := f.open(f.t.Context(), i).List(t.Context()); err == nil {
		t.Fatal("accepted lost daemon")
	}
	f.offline = false
	f.engine = "different-engine"
	if _, err := f.open(f.t.Context(), i).List(t.Context()); err == nil {
		t.Fatal("accepted replacement daemon")
	}
	f.engine = "engine-one"
	f.reconcile(i)
	if len(i.Calls().Released) != 0 || !slices.Equal(f.calls, []string{startAction}) {
		t.Fatal("restarted or revoked active worker")
	}
	f.Finish(active.ID, runnertest.Success)
	f.reconcile(i)
	if f.created[0] == nil || len(i.Calls().Released) != 1 {
		t.Fatal("lost retained container or token cleanup")
	}
	if _, err := os.Stat(delivery); !os.IsNotExist(err) {
		t.Fatal("retained private delivery")
	}
}

func TestRemoved(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1, TTL: time.Hour})
	i, _ := f.start()
	f.created[0] = nil
	f.reconcile(i)
	runs, err := f.open(f.t.Context(), i).List(t.Context())
	if err != nil || len(runs) != 1 || !runs[0].Settled || !runs[0].Failed || len(i.Calls().Released) != 1 || len(f.created) != 1 {
		t.Fatalf("did not settle lost container: %v", err)
	}
}

func TestRateLimitRequiresConfirmedExit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		modify func(*docker.ContainerState)
	}{
		{"dead status", func(s *docker.ContainerState) { s.Status = "dead" }},
		{"dead flag", func(s *docker.ContainerState) { s.Dead = true }},
		{"out of memory", func(s *docker.ContainerState) { s.OOMKilled = true }},
		{"missing finish", func(s *docker.ContainerState) { s.FinishedAt = time.Time{} }},
		{"missing start", func(s *docker.ContainerState) { s.StartedAt = time.Time{} }},
		{"engine error", func(s *docker.ContainerState) { s.Error = "runtime failure" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1, TTL: time.Hour, RetryOnRateLimit: true})
			i, active := f.start()
			f.mu.Lock()
			state := &f.created[0].State
			*state = docker.ContainerState{Status: exitedStatus, ExitCode: worker.RateLimitExitCode, StartedAt: active.StartedAt, FinishedAt: time.Now()}
			tc.modify(state)
			f.mu.Unlock()
			f.reconcile(i)
			runs, err := f.open(t.Context(), i).List(t.Context())
			if err != nil || len(runs) != 1 || !runs[0].Settled || !runs[0].Failed {
				t.Fatalf("want one settled failure without retry, got %v: %v", runs, err)
			}
		})
	}
}

func TestDeadline(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Nanosecond, Concurrency: 1})
	f.ignoreStop = true
	i, _ := f.start()
	f.reconcile(i)
	if !slices.Equal(f.calls, []string{startAction, "stop", killAction, ""}) || f.created[0] != nil || len(i.Calls().Released) != 1 {
		t.Fatalf("deadline escalation and immediate cleanup: %q", f.calls)
	}
}

func TestGC(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, active := f.start()
	f.Finish(active.ID, runnertest.Failure)
	f.failDelete = true
	r := f.open(f.t.Context(), i)
	_ = job.New(r, i, 1, metrics.New(prometheus.NewRegistry())).Reconcile(t.Context())
	if len(i.Calls().Released) != 1 || f.created[0] == nil {
		t.Fatal("failed deletion changed release")
	}
	f.failDelete = false
	f.reconcile(i)
	if f.created[0] != nil {
		t.Fatal("orphan was not collected")
	}
}

func TestForeign(t *testing.T) {
	t.Parallel()
	f := newFixture(t, runnertest.Options{Deadline: time.Minute, Concurrency: 1})
	i, active := f.start()
	c := f.created[0]
	grant := filepath.Join(c.Mounts[0].Source, "grant")
	if err := os.Remove(grant); err != nil {
		t.Fatal(err)
	}
	c.Config.Labels[runLabel] = "foreign"
	r := f.open(t.Context(), i)
	runs, err := r.List(t.Context())
	if err != nil || len(runs) != 1 || runs[0].ID != active.ID || runs[0].State != queue.Running {
		t.Fatalf("lost occupied slot: %v", err)
	}
	if _, err := os.Stat(grant); !os.IsNotExist(err) || len(i.Calls().Released) != 0 || !slices.Equal(f.calls, []string{startAction}) || f.created[0] != c {
		t.Fatal("touched foreign container or credential")
	}
	c.Config.Labels[runLabel] = active.ID
	f.reconcile(i)
	if _, err := os.Stat(grant); err != nil {
		t.Fatal("did not recover grant", err)
	}
	f.Finish(active.ID, runnertest.Success)
	f.reconcile(i)
	if len(i.Calls().Released) != 1 || f.created[0] != nil {
		t.Fatal("did not recover completion")
	}
}

var _ job.Runner = (*docker.Runner)(nil)
