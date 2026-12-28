//go:build linux || darwin

package runner_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/sweep"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
)

func damage(t *testing.T, dir, key, old, replacement string) {
	t.Helper()
	root, err := os.OpenRoot(filepath.Join(dir, "repos"))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	path := key + ".json"
	data, err := root.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(data, []byte(old)) != 1 {
		t.Fatalf("expected exactly one %q in saved record", old)
	}
	if err := root.WriteFile(path, bytes.Replace(data, []byte(old), []byte(replacement), 1), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestDamagedWaitingRecord(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, old, replacement string }{
		{"repository", repo, "example-org/App"},
		{"platform", "gitlab", "github"},
		{"endpoint", "https://forge.example", "https://other.example"},
		{"command", "worker", "helper"},
		{"missing checksum", `"Checksum"`, `"Missing"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dir := stateDir(t)
			spec := runner.Spec{Command: []string{"worker"}, Platform: vcs.Platform{Name: "gitlab", Endpoint: "https://forge.example", Deadline: time.Hour}}
			i := new(issuer)
			r := runner.New(open(t, dir), spec, i, func(context.Context, runner.Ticket, *os.File) error {
				t.Error("launched damaged record")
				return nil
			})
			run := waiting(t, r)
			damage(t, dir, run.Key, tc.old, tc.replacement)
			if _, started, err := r.Start(ctx, run, vcs.Credential{Value: "waiting-grant"}); err == nil || started || i.discarded != 1 {
				t.Error("did not reject damaged waiter and discard its credential")
			}
			want := job.Run{Entry: queue.Entry{Key: run.Key, State: queue.Running}}
			if runs, err := r.List(ctx); err != nil || len(runs) != 1 || runs[0] != want {
				t.Errorf("expected only a reserved slot for damaged waiter: %v", err)
			}
		})
	}
}

func TestUnreadableHistoryReservesSlot(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	r := runner.New(open(t, dir), runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}, nil, nil)
	run := waiting(t, r)
	path := filepath.Join(dir, "repos", run.Key+".json")
	want := job.Run{Entry: queue.Entry{Key: run.Key, State: queue.Running}}
	for range 2 {
		if err := os.Chmod(path, 0); err != nil {
			t.Fatal(err)
		}
		var scans sync.WaitGroup
		for range 3 {
			scans.Go(func() {
				if runs, err := r.List(t.Context()); err != nil || len(runs) != 1 || runs[0] != want {
					t.Errorf("unreadable record did not reserve a slot: %v", err)
				}
			})
		}
		scans.Wait()
		if err := os.Chmod(path, 0o600); err != nil {
			t.Fatal(err)
		}
		if runs, err := r.List(t.Context()); err != nil || len(runs) != 1 || runs[0].ID != run.ID || runs[0].State != queue.Waiting {
			t.Fatalf("did not recover original waiter: %v", err)
		}
	}
}

type repositories []vcs.Repository

func (repos repositories) Repositories(context.Context) ([]vcs.Repository, error) { return repos, nil }

func TestDamagedHistoryIsolatedUntilRepair(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := stateDir(t)
	store := open(t, dir)
	i := new(issuer)
	spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}, Concurrency: 2}
	r := runner.New(store, spec, i, func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
		if _, err := ticket.Claim(ctx, store); err != nil {
			return err
		}
		return ticket.Finish(ctx, store, false)
	})
	first, started, err := r.Start(ctx, waiting(t, r), vcs.Credential{Value: "held"})
	if err != nil || !started || first.State != queue.Finished {
		t.Fatalf("first start: %v", err)
	}
	damage(t, dir, first.Key, `"Checksum"`, `"Broken"`)
	if err := r.Cleanup(ctx, first, time.Now().Add(time.Minute)); err == nil || i.released != 0 {
		t.Fatal("accepted stale cleanup for damaged history")
	}
	const healthy = "example-org/healthy"
	repos := repositories{{FullName: repo}, {FullName: healthy}}
	s := sweep.New(repos, filter.New([]string{"example-org/*"}, true), func(ctx context.Context, name string) error {
		_, err := r.Enqueue(ctx, name, queue.TriggerSchedule, nil)
		return err
	}, metrics.New(prometheus.NewRegistry()))
	if err := s.Sweep(ctx); err == nil {
		t.Fatal("sweep accepted damaged history")
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 2 {
		t.Fatalf("list after sweep: %v", err)
	}
	for _, run := range runs {
		if run.Repository != healthy {
			continue
		}
		next, ok, err := r.Start(ctx, run, vcs.Credential{Value: "healthy"})
		if err != nil || !ok {
			t.Fatalf("start in remaining slot: %v", err)
		}
		if err := r.Cleanup(ctx, next, time.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
		if ok, err := r.Settle(ctx, next, false); err != nil || !ok {
			t.Fatalf("settle healthy run: %v", err)
		}
	}
	if runs, err := r.List(ctx); err != nil || len(runs) != 1 || runs[0].Key != first.Key || runs[0].State != queue.Running || i.released != 1 || i.discarded != 0 {
		t.Fatalf("expected only damaged history after retirement: %v", err)
	}
	damage(t, dir, first.Key, `"Broken"`, `"Checksum"`)
	if runs, err := r.List(ctx); err != nil || len(runs) != 1 || runs[0] != first {
		t.Fatalf("repaired history did not recover original completion: %v", err)
	}
	if err := r.Cleanup(ctx, first, time.Now().Add(time.Minute)); err != nil || i.released != 2 {
		t.Fatalf("cleanup after repair: %v", err)
	}
}

func TestStartRejectsModifiedObservation(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*job.Run){
		"repository": func(run *job.Run) { run.Repository = "example-org/App" },
		"key":        func(run *job.Run) { run.Key = "" },
		"state":      func(run *job.Run) { run.State = queue.Finished },
		"trigger":    func(run *job.Run) { run.Trigger = queue.TriggerManual },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			i := new(issuer)
			spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}
			r := runner.New(open(t, stateDir(t)), spec, i, func(context.Context, runner.Ticket, *os.File) error {
				t.Error("launched modified observation")
				return nil
			})
			run := waiting(t, r)
			change(&run)
			if _, started, err := r.Start(t.Context(), run, vcs.Credential{Value: "modified-grant"}); err == nil || started || i.discarded != 1 {
				t.Error("did not reject observation and discard its credential")
			}
		})
	}
}

func TestDamagedRunningRecordBlocksClaim(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := stateDir(t)
	store := open(t, dir)
	spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}, Concurrency: 1}
	attempts, claims := 0, 0
	r := runner.New(store, spec, new(issuer), func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
		attempts++
		if _, err := ticket.Claim(ctx, store); err != nil {
			return err
		}
		claims++
		return nil
	})
	first := waiting(t, r)
	if _, started, err := r.Start(ctx, first, vcs.Credential{Value: "first"}); err != nil || !started {
		t.Fatalf("first start: %v", err)
	}
	if _, err := r.Enqueue(ctx, "example-org/next", queue.TriggerManual, nil); err != nil {
		t.Fatal(err)
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 2 {
		t.Fatalf("list: %v", err)
	}
	damage(t, dir, first.Key, `"End":"0001-01-01T00:00:00Z"`, `"End":"2026-01-01T00:00:00Z"`)
	for _, run := range runs {
		if run.State == queue.Waiting {
			if _, started, err := r.Start(ctx, run, vcs.Credential{Value: "second"}); err == nil || started || claims != 1 {
				t.Error("damaged completion freed a slot")
			}
		}
	}
	if attempts != 2 {
		t.Fatalf("expected both claims to reach the capacity check, got %d", attempts)
	}
	runs, err = r.List(ctx)
	if err != nil || len(runs) != 2 {
		t.Fatalf("list after damage: %v", err)
	}
	plan := queue.NewPlan([]queue.Entry{runs[0].Entry, runs[1].Entry}, 1)
	if _, ok := plan.Next(); ok || plan.Running() != 1 || plan.Waiting() != 1 {
		t.Error("damaged record did not reserve the only slot")
	}
}
