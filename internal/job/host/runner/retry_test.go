//go:build linux || darwin

package runner_test

import (
	"context"
	"os"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

func TestRateLimitedFinish(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                                      string
		enabled, ordinary, missing, noStart, want bool
		elapsed                                   time.Duration
	}{
		{name: "opted in", enabled: true, elapsed: time.Minute, want: true},
		{name: "opted out", elapsed: time.Minute},
		{name: "ordinary failure", enabled: true, ordinary: true, elapsed: time.Minute},
		{name: "no finish time", enabled: true, missing: true, elapsed: time.Minute},
		{name: "no start time", enabled: true, noStart: true, elapsed: time.Minute},
		{name: "at deadline", enabled: true, elapsed: time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := stateDir(t)
			synctest.Test(t, func(t *testing.T) {
				store := open(t, dir)
				spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}
				spec.RetryOnRateLimit = tc.enabled
				r := runner.New(store, spec, new(issuer), nil)
				queued := waiting(t, r)
				spec.RetryOnRateLimit = !tc.enabled
				var ticket runner.Ticket
				r = runner.New(store, spec, new(issuer), func(ctx context.Context, id runner.Ticket, _ *os.File) error {
					ticket = id
					_, err := id.Claim(ctx, store)
					return err
				})
				started := time.Now()
				startRetryTestRun(t, r, queued)
				if tc.noStart {
					started = time.Time{}
				}
				time.Sleep(tc.elapsed)
				finished := time.Now()
				if tc.missing {
					finished = time.Time{}
				}
				if tc.ordinary {
					if err := ticket.FinishAt(t.Context(), store, true, started, finished); err != nil {
						t.Fatal(err)
					}
				} else {
					finishRateLimited(t, ticket, store, started, finished)
				}
				r = runner.New(open(t, dir), spec, new(issuer), nil)
				got, ok, err := r.Finished(t.Context(), queued.Name)
				if err != nil || !ok || got.State != queue.Finished || !got.Failed || got.Retryable != tc.want || !got.StartedAt.Equal(started) || !got.FinishedAt.Equal(finished) {
					t.Fatalf("durable completion = %+v, found %v, err %v", got, ok, err)
				}
			})
		})
	}
}

func startRetryTestRun(t *testing.T, r *runner.Runner, run job.Run) job.Run {
	t.Helper()
	started, ok, err := r.Start(t.Context(), run, vcs.Credential{Value: "retry-test-credential"})
	if err != nil || !ok {
		t.Fatalf("start: %v, counted %v", err, ok)
	}
	return started
}

func finishRateLimited(t *testing.T, ticket runner.Ticket, store *host.Store, started, finished time.Time) {
	t.Helper()
	if err := ticket.FinishRateLimitedAt(t.Context(), store, started, finished); err != nil {
		t.Fatal(err)
	}
}

func TestDurableRetryBudgetAndEligibility(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	synctest.Test(t, func(t *testing.T) {
		f := newRetryFixture(t, dir)
		run := waiting(t, f.runner)
		for i, delay := range []time.Duration{5 * time.Minute, 10 * time.Minute} {
			previous := f.complete(t, run)
			at, ok := previous.NextRetry()
			if !ok || at.Sub(previous.FinishedAt) < delay || at.Sub(previous.FinishedAt) >= delay+time.Minute {
				t.Fatalf("next retry = %v, eligible %v, for retry %d", at, ok, i+1)
			}
			f.enqueue(t, queue.TriggerRetry, &previous, queue.Queued)
			f.enqueue(t, queue.TriggerRetry, &previous, queue.AlreadyQueued)
			f.settle(t, previous)
			f.reopen(t, dir)
			run = f.waiter(t, at, i+1)
			f.rejectStart(t, run)
			if f.launches != i+1 || f.claims != i+1 {
				t.Fatalf("cooldown created a launch: %d launches, %d claims", f.launches, f.claims)
			}
			time.Sleep(time.Until(at) - time.Nanosecond)
			f.rejectStart(t, run)
			if f.launches != i+1 {
				t.Fatalf("cooldown staged a launch before eligibility: %d launches", f.launches)
			}
			time.Sleep(time.Nanosecond)
			fresh := f.waiter(t, at, i+1)
			f.rejectStart(t, run)
			run = fresh
		}
		previous := f.complete(t, run)
		f.enqueue(t, queue.TriggerRetry, &previous, queue.AlreadyQueued)
		if _, ok := previous.NextRetry(); ok || f.claims != 3 {
			t.Fatalf("retry budget not exhausted, %d claims", f.claims)
		}
	})
}

func TestRetrySettlementReplaysAroundPendingCleanup(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	synctest.Test(t, func(t *testing.T) {
		f := newRetryFixture(t, dir)
		old := f.complete(t, waiting(t, f.runner))
		at, _ := old.NextRetry()
		f.enqueue(t, queue.TriggerRetry, &old, queue.Queued)
		first := f.waiter(t, at, 1)
		f.reopen(t, dir)
		f.enqueue(t, queue.TriggerRetry, &old, queue.AlreadyQueued)
		if counted, err := f.runner.Settle(t.Context(), old, true); !counted || err != nil {
			t.Fatalf("record pending cleanup after publication: %v, %v", counted, err)
		}
		f.reopen(t, dir)
		pending, ok, err := f.runner.Finished(t.Context(), old.Name)
		if !ok || err != nil || !pending.CleanupPending {
			t.Fatalf("pending cleanup did not survive restart: %v", err)
		}
		f.enqueue(t, queue.TriggerRetry, &pending, queue.AlreadyQueued)
		if f.waiter(t, at, 1).ID != first.ID {
			t.Fatal("retry changed while credential cleanup was pending")
		}
		if err := f.runner.Cleanup(t.Context(), pending, time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if counted, err := f.runner.Settle(t.Context(), pending, false); counted || err != nil {
			t.Fatalf("finish pending cleanup without counting old run again: %v, %v", counted, err)
		}
		if f.waiter(t, at, 1).ID != first.ID {
			t.Fatal("retry changed after credential revocation")
		}
	})
}

func TestRetryPromotionResetsEnqueueAgeAndFencesObservation(t *testing.T) {
	t.Parallel()
	for _, trigger := range []queue.Trigger{queue.TriggerManual, queue.TriggerWebhook} {
		t.Run(string(trigger), func(t *testing.T) {
			t.Parallel()
			dir := stateDir(t)
			synctest.Test(t, func(t *testing.T) {
				f := newRetryFixture(t, dir)
				previous := f.complete(t, waiting(t, f.runner))
				at, _ := previous.NextRetry()
				f.enqueue(t, queue.TriggerRetry, &previous, queue.Queued)
				f.settle(t, previous)
				delayed := f.waiter(t, at, 1)
				f.enqueue(t, queue.TriggerSchedule, nil, queue.AlreadyQueued)
				time.Sleep(time.Minute)
				f.enqueue(t, trigger, nil, queue.AlreadyQueued)
				f.rejectStart(t, delayed)
				list, err := f.runner.List(t.Context())
				if err != nil || len(list) != 1 {
					t.Fatalf("list after promotion: %v, %v", list, err)
				}
				promoted := list[0]
				if promoted.ID != delayed.ID || promoted.Trigger != trigger || promoted.RetryCount != 0 || !promoted.NotBefore.IsZero() || !promoted.QueuedAt.Equal(time.Now()) {
					t.Fatalf("promoted retry = %+v", promoted)
				}
				startRetryTestRun(t, f.runner, promoted)
				f.rejectStart(t, promoted)
				if f.claims != 2 {
					t.Fatalf("claims = %d, want 2", f.claims)
				}
			})
		})
	}
}

func TestEnqueueOnlyPromotionFencesStagedRetry(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	synctest.Test(t, func(t *testing.T) {
		f := newRetryFixture(t, dir)
		previous := f.complete(t, waiting(t, f.runner))
		at, _ := previous.NextRetry()
		f.enqueue(t, queue.TriggerRetry, &previous, queue.Queued)
		f.settle(t, previous)
		time.Sleep(time.Until(at))
		run := f.waiter(t, at, 1)
		spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}
		manual := runner.New(open(t, dir), spec, nil, nil)
		leader := runner.New(f.store, spec, f.issuer, func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
			if got, err := manual.Enqueue(ctx, repo, queue.TriggerManual, nil); got != queue.AlreadyQueued || err != nil {
				t.Fatalf("manual enqueue = %s, %v", got, err)
			}
			_, err := ticket.Claim(ctx, f.store)
			if err == nil {
				t.Error("superseded attempt claimed")
			}
			return err
		})
		if _, ok, err := leader.Start(t.Context(), run, vcs.Credential{Value: "superseded-grant"}); ok || err == nil || f.issuer.discarded != 1 {
			t.Fatalf("superseded start: counted %v, err %v, discarded %d", ok, err, f.issuer.discarded)
		}
		promoted := waiting(t, f.runner)
		if promoted.Trigger != queue.TriggerManual || promoted.ID != run.ID {
			t.Fatalf("lost promoted waiter: %+v", promoted)
		}
		startRetryTestRun(t, f.runner, promoted)
	})
}

func TestRetryUsesDurablePredecessorAndDoesNotRecreateDroppedSuccessor(t *testing.T) {
	t.Parallel()
	dir := stateDir(t)
	synctest.Test(t, func(t *testing.T) {
		f := newRetryFixture(t, dir)
		f.enqueue(t, queue.TriggerRetry, nil, queue.AlreadyQueued)
		previous := f.complete(t, waiting(t, f.runner))
		at, _ := previous.NextRetry()
		optedOut := runner.New(f.store, runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}}, f.issuer, nil)
		if got, err := optedOut.Enqueue(t.Context(), repo, queue.TriggerRetry, &previous); got != queue.AlreadyQueued || err != nil {
			t.Fatalf("retry while opted out = %s, %v", got, err)
		}
		stale := previous
		stale.FinishedAt = stale.FinishedAt.Add(-time.Hour)
		stale.RetryCount = 2
		f.enqueue(t, queue.TriggerRetry, &stale, queue.Queued)
		if err := f.runner.Drop(t.Context(), f.waiter(t, at, 1)); err != nil {
			t.Fatal(err)
		}
		f.reopen(t, dir)
		f.enqueue(t, queue.TriggerRetry, &previous, queue.AlreadyQueued)
		f.settle(t, previous)
		f.enqueue(t, queue.TriggerRetry, &previous, queue.AlreadyQueued)
		if runs, err := f.runner.List(t.Context()); len(runs) != 0 || err != nil {
			t.Fatalf("recreated a dropped successor: %v, %v", runs, err)
		}
	})
}

type retryFixture struct {
	store    *host.Store
	runner   *runner.Runner
	issuer   *issuer
	ticket   runner.Ticket
	claims   int
	launches int
}

func newRetryFixture(t *testing.T, dir string) *retryFixture {
	t.Helper()
	f := &retryFixture{issuer: new(issuer)}
	f.reopen(t, dir)
	return f
}

func (f *retryFixture) reopen(t *testing.T, dir string) {
	t.Helper()
	f.store = open(t, dir)
	spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}, RetryOnRateLimit: true}
	f.runner = runner.New(f.store, spec, f.issuer, func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
		f.launches++
		f.ticket = ticket
		if _, err := ticket.Claim(ctx, f.store); err != nil {
			return err
		}
		f.claims++
		return nil
	})
}

func (f *retryFixture) complete(t *testing.T, run job.Run) job.Run {
	t.Helper()
	startRetryTestRun(t, f.runner, run)
	finishRateLimited(t, f.ticket, f.store, time.Now(), time.Now())
	finished, ok, err := f.runner.Finished(t.Context(), run.Name)
	if !ok || err != nil {
		t.Fatalf("lookup completion: %v, found %v", err, ok)
	}
	return finished
}

func (f *retryFixture) enqueue(t *testing.T, trigger queue.Trigger, previous *job.Run, want queue.Outcome) {
	t.Helper()
	got, err := f.runner.Enqueue(t.Context(), repo, trigger, previous)
	if got != want || err != nil {
		t.Fatalf("enqueue %s = %s, %v, want %s", trigger, got, err, want)
	}
}

func (f *retryFixture) settle(t *testing.T, previous job.Run) {
	t.Helper()
	if err := f.runner.Cleanup(t.Context(), previous, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if ok, err := f.runner.Settle(t.Context(), previous, false); !ok || err != nil {
		t.Fatalf("settle: %v, counted %v", err, ok)
	}
}

func (f *retryFixture) waiter(t *testing.T, at time.Time, count int) job.Run {
	t.Helper()
	list, err := f.runner.List(t.Context())
	i := slices.IndexFunc(list, func(run job.Run) bool { return run.State == queue.Waiting })
	if err != nil || i < 0 {
		t.Fatalf("list retry: %v, %v", list, err)
	}
	run := list[i]
	if run.Trigger != queue.TriggerRetry || run.RetryCount != count || !run.NotBefore.Equal(at) {
		t.Fatalf("retry = %+v, want count %d and due %v", run, count, at)
	}
	return run
}

func (f *retryFixture) rejectStart(t *testing.T, run job.Run) {
	t.Helper()
	if _, ok, err := f.runner.Start(t.Context(), run, vcs.Credential{Value: "rejected"}); ok || err == nil {
		t.Fatalf("invalid observation started, counted %v, err %v", ok, err)
	}
}
