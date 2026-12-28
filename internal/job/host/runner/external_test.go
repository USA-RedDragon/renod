//go:build linux || darwin

package runner_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

func TestExternalClaim(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := open(t, stateDir(t))
	spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Minute}, Retention: time.Hour}
	var ticket runner.Ticket
	launch := func(ctx context.Context, id runner.Ticket, _ *os.File) error {
		ticket = id
		pinned, err := id.Prepared(ctx, store)
		if err != nil || string(pinned.External) != `"old"` {
			t.Fatalf("lost frozen launch settings: %v", err)
		}
		_, err = id.Claim(ctx, store)
		return err
	}
	spec.External = []byte(`"old"`)
	r := runner.New(store, spec, new(issuer), launch)
	observed := waiting(t, r)
	spec.External = []byte(`"new"`)
	r = runner.New(store, spec, new(issuer), launch)
	_, _, err := r.Start(ctx, observed, vcs.Credential{Value: "external-grant"})
	if err != nil {
		t.Fatal(err)
	}
	runner.SetBoot(r, "910b1fca-825e-4dc0-b461-8b8493f18810")
	list, err := r.List(ctx)
	if err != nil || len(list) != 1 || list[0].State != queue.Running {
		t.Fatalf("external run lost without observing exit: %v", err)
	}
	live, err := r.Lookup(ctx, observed.Name)
	if err != nil || live.State != queue.Running || live.ID != observed.ID {
		t.Fatalf("stale lookup: %v", err)
	}
	attempt, deadline, ok := runner.Attempt(live)
	if !ok || attempt != ticket || deadline.IsZero() {
		t.Fatal("wrong active attempt")
	}
	calls := 0
	publish := func(_ *os.Root, exec runner.Execution) error {
		calls++
		if exec.Credential.Value != "external-grant" || !exec.Deadline.Equal(deadline) {
			t.Fatal("wrong grant")
		}
		return nil
	}
	if err := ticket.Deliver(ctx, store, publish); err != nil {
		t.Fatal(err)
	}
	if err := ticket.FinishAt(ctx, store, false, time.Time{}, time.Now().Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := ticket.Deliver(ctx, store, publish); err == nil || calls != 1 {
		t.Fatal("late grant")
	}
	list, err = r.List(ctx)
	if err != nil || len(list) != 1 || list[0].State != queue.Finished {
		t.Fatalf("missing exit: %v", err)
	}
	if err := r.Cleanup(ctx, list[0], time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Settle(ctx, list[0], false); err != nil {
		t.Fatal(err)
	}
	if list, err = r.List(ctx); err != nil || len(list) != 0 {
		t.Fatalf("retention not measured from engine exit: %v", err)
	}
}
