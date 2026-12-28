//go:build linux || darwin

package runner_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

const repo = "example-org/app"

type issuer struct{ discarded, released int }

func (i *issuer) Discard(context.Context, vcs.Credential)       { i.discarded++ }
func (i *issuer) Release(context.Context, vcs.Credential) error { i.released++; return nil }

func open(t *testing.T, dir string) *host.Store {
	t.Helper()
	store, err := host.Open(t.Context(), dir, "local")
	if err != nil {
		t.Fatal(err)
	}
	return store
}
func waiting(t *testing.T, r *runner.Runner) job.Run {
	t.Helper()
	if _, err := r.Enqueue(t.Context(), repo, queue.TriggerSchedule, nil); err != nil {
		t.Fatal(err)
	}
	runs, err := r.List(t.Context())
	if err != nil || len(runs) != 1 || runs[0].State != queue.Waiting {
		t.Fatalf("missing waiter: %v", err)
	}
	return runs[0]
}
func TestFreshStateDirectoryDoesNotAdoptPreviousRuns(t *testing.T) {
	t.Parallel()
	dir := filepath.Dir(stateDir(t))
	oldStore := open(t, filepath.Join(dir, "renovate-server"))
	spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}
	old := runner.New(oldStore, spec, new(issuer), nil)
	prior := waiting(t, old)
	newStore := open(t, filepath.Join(dir, "renod"))
	next := runner.New(newStore, spec, new(issuer), nil)
	if oldStore.ID() == newStore.ID() {
		t.Fatal("fresh state reused the previous installation ID")
	}
	if runs, err := next.List(t.Context()); err != nil || len(runs) != 0 {
		t.Fatalf("fresh state adopted %d old runs, error %v", len(runs), err)
	}
	if runs, err := old.List(t.Context()); err != nil || len(runs) != 1 || runs[0].ID != prior.ID || runs[0].State != queue.Waiting {
		t.Fatalf("previous run did not remain waiting: %v", err)
	}
}

func TestFencedAfterRestart(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	store := open(t, dir)
	i := new(issuer)
	var delayed runner.Ticket
	r := runner.New(store, runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}, i, func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
		delayed = ticket
		next, err := host.Open(ctx, dir, "local")
		if err != nil {
			return err
		}
		other := runner.New(next, runner.Spec{}, i, nil)
		_, err = other.List(ctx)
		return err
	})
	observed := waiting(t, r)
	if _, ok, err := r.Start(t.Context(), observed, vcs.Credential{Value: "marker"}); err == nil || ok {
		t.Fatal("abandoned attempt reported started")
	}
	if _, err := delayed.Claim(t.Context(), store); err == nil {
		t.Fatal("late claim accepted")
	}
	if i.discarded != 1 {
		t.Fatalf("discarded %d credentials", i.discarded)
	}
	if next := waiting(t, r); next.ID != observed.ID || !next.QueuedAt.Equal(observed.QueuedAt) {
		t.Fatal("waiter replaced")
	}
}

func TestLostSupervisor(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	store := open(t, dir)
	i := new(issuer)
	var ticket runner.Ticket
	r := runner.New(store, runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}, i, func(ctx context.Context, id runner.Ticket, _ *os.File) error {
		ticket = id
		if _, err := id.Claim(ctx, store); err != nil {
			return err
		}
		return errors.New("lost acknowledgment")
	})
	ctx := t.Context()
	observed := waiting(t, r)
	if _, ok, err := r.Start(ctx, observed, vcs.Credential{Value: "marker"}); err != nil || !ok {
		t.Fatalf("lost confirmed claim: %v", err)
	}
	if _, err := ticket.Claim(ctx, store); err == nil {
		t.Fatal("second claim accepted")
	}
	if _, err := r.Enqueue(ctx, repo, queue.TriggerManual, nil); err != nil {
		t.Fatal(err)
	}
	list, err := r.List(ctx)
	if err != nil || len(list) != 1 || list[0].State != queue.Running || i.discarded != 0 {
		t.Fatalf("not quarantined: %v", err)
	}
	scratch := filepath.Join(dir, ticket.Dir(), "scratch")
	if err := os.Mkdir(scratch, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ticket.Dir(), "confirmed-stopped"), []byte(ticket.Attempt), 0o600); err != nil {
		t.Fatal(err)
	}
	list, err = r.List(ctx)
	if err != nil || len(list) != 1 || !list[0].Failed || !list[0].PendingRerun {
		t.Fatalf("lost failed rerun: %v", err)
	}
	if err := r.Cleanup(ctx, list[0], time.Now().Add(time.Second)); err != nil || i.released != 1 {
		t.Fatalf("release: %v", err)
	}
	if _, err := os.Stat(scratch); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("retained worker scratch after operator confirmation")
	}
	if _, err := r.Enqueue(ctx, repo, list[0].Rerun, &list[0]); err != nil {
		t.Fatal(err)
	}
	if ok, err := r.Settle(ctx, list[0], false); err != nil || !ok {
		t.Fatalf("settle: %v", err)
	}
	if next := waiting(t, r); next.ID == observed.ID || next.Trigger != queue.TriggerManual {
		t.Fatal("lost successor")
	}
	if _, err := os.Stat(filepath.Join(dir, ticket.Dir())); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("retained attempt at zero TTL")
	}
}
func TestStalePlanCannotExceedLimit(t *testing.T) {
	t.Parallel()
	store := open(t, stateDir(t))
	i := new(issuer)
	var claims int
	r := runner.New(store, runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}, Concurrency: 1}, i, func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
		if _, err := ticket.Claim(ctx, store); err != nil {
			return err
		}
		claims++
		return nil
	})
	ctx := t.Context()
	first := waiting(t, r)
	if _, err := r.Enqueue(ctx, "example-org/urgent", queue.TriggerManual, nil); err != nil {
		t.Fatal(err)
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 2 {
		t.Fatalf("list: %v", err)
	}
	for _, run := range runs {
		if run.ID != first.ID {
			if _, ok, err := r.Start(ctx, run, vcs.Credential{Value: "urgent"}); err != nil || !ok {
				t.Fatalf("urgent: %v", err)
			}
		}
	}
	if _, ok, err := r.Start(ctx, first, vcs.Credential{Value: "late"}); ok || err == nil || claims != 1 || i.discarded != 1 {
		t.Fatalf("late dispatch: %v, %d claims %d discarded", err, claims, i.discarded)
	}
}

func TestInterruptedPublication(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	store := open(t, dir)
	stage := filepath.Join(dir, "repos", ".stage-"+rand.Text())
	if err := os.WriteFile(stage, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := runner.New(store, runner.Spec{}, nil, nil)
	if runs, err := r.List(t.Context()); err != nil || len(runs) != 0 {
		t.Fatalf("interrupted publication: %v", err)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("leaked interrupted publication")
	}
}

func stateDir(t *testing.T) string {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(base, "state")
}
