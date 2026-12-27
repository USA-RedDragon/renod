//go:build linux || darwin

package runner_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const (
	beforeBoot = "910b1fca-825e-4dc0-b461-8b8493f18810"
	afterBoot  = "b89e493e-aa6e-46f1-b8ab-bafeb349e85d"
)

type grants struct{ issuer }

func (*grants) Acquire(context.Context, string) (vcs.Credential, error) {
	return vcs.Credential{Value: "synthetic"}, nil
}

func TestBootRecovery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, prior, current string
		reboot               bool
	}{
		{"same", beforeBoot, beforeBoot, false}, {"missing prior", "", afterBoot, false}, {"missing now", beforeBoot, "", false}, {"invalid prior", "bad", afterBoot, false}, {"invalid now", beforeBoot, "bad", false}, {"reboot", beforeBoot, afterBoot, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dir := stateDir(t)
			store := open(t, dir)
			creds := new(grants)
			const other = "example-org/next"
			var starts []string
			var current runner.Ticket
			var held *os.File
			launch := func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
				boot := tc.current
				if len(starts) == 0 {
					boot = tc.prior
				}
				run, err := runner.ClaimForBoot(ctx, store, ticket, boot)
				if err != nil {
					return err
				}
				starts = append(starts, run.Repository)
				current = ticket
				return nil
			}
			spec := runner.Spec{Platform: vcs.Platform{Deadline: time.Hour}, Concurrency: 1, Retention: time.Hour}
			m := metrics.New(prometheus.NewRegistry())
			backend := runner.New(store, spec, creds, launch)
			runner.SetBoot(backend, tc.current)
			controller := job.New(backend, creds, 1, m)
			enqueue := func(name string, want queue.Outcome) {
				t.Helper()
				if got, err := controller.Enqueue(ctx, name, queue.TriggerManual); err != nil || got != want {
					t.Fatalf("enqueue %s: %s %v", name, got, err)
				}
			}
			reconcile := func() {
				t.Helper()
				if err := controller.Reconcile(ctx); err != nil {
					t.Fatal(err)
				}
			}
			enqueue(repo, queue.Queued)
			reconcile()
			enqueue(repo, queue.Rerun)
			enqueue(other, queue.Queued)
			scratch := filepath.Join(dir, current.Dir(), "scratch")
			if err := os.Mkdir(scratch, 0700); err != nil {
				t.Fatal(err)
			}
			if err := store.WithLock(ctx, func(root *os.Root) error {
				var err error
				held, err = host.TryLock(root, current.Dir()+"/attempt.lock")
				return err
			}); err != nil {
				t.Fatal(err)
			}
			reconcile()
			if err := held.Close(); err != nil {
				t.Fatal(err)
			}
			if len(starts) != 1 || creds.released != 0 {
				t.Fatal("recovered a live supervisor")
			}
			reconcile()
			if !tc.reboot {
				if len(starts) != 1 || creds.released != 0 || testutil.ToFloat64(m.Running) != 1 {
					t.Fatal("lost quarantine without proof")
				}
				if _, err := os.Stat(scratch); err != nil {
					t.Fatal(err)
				}
				return
			}
			if !slices.Equal(starts, []string{repo, other}) || creds.released != 1 || testutil.ToFloat64(m.RunsFinished.WithLabelValues("failure")) != 1 {
				t.Fatalf("failed to recover slot after reboot: %v, %d released", starts, creds.released)
			}
			if _, err := os.Stat(scratch); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("orphaned scratch survived reboot")
			}
			if err := current.Finish(ctx, store, false); err != nil {
				t.Fatal(err)
			}
			reconcile()
			if !slices.Equal(starts, []string{repo, other, repo}) {
				t.Fatalf("pending rerun lost: %v", starts)
			}
		})
	}
}
