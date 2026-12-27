package cmd_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes/leader"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

type termWorkers struct {
	job.Runner
	vcs.ReleaseStore
	watch, revoke, sweep chan struct{}
	stopped              atomic.Int32
}

func (w *termWorkers) List(context.Context) ([]job.Run, error) { return nil, nil }

func (w *termWorkers) wait(ctx context.Context, gate chan struct{}) {
	<-ctx.Done()
	w.stopped.Add(1)
	<-gate
}

func (w *termWorkers) Watch(ctx context.Context, _ func(job.Change)) { w.wait(ctx, w.watch) }

func (w *termWorkers) PendingReleases(ctx context.Context) ([]vcs.Credential, error) {
	w.wait(ctx, w.revoke)
	return nil, nil
}

func TestObservedSuccessorJoinsTermWorkers(t *testing.T) {
	t.Parallel()
	key := fixtureKey(t)
	for _, last := range []string{"watch", "revocations", "sweep"} {
		t.Run(last, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				workers := &termWorkers{watch: make(chan struct{}), revoke: make(chan struct{}), sweep: make(chan struct{})}
				gh, err := github.New("https://api.example.com", 1, key, &http.Client{})
				if err != nil {
					t.Fatal(err)
				}
				gh.SetReleaseStore(workers)
				m := metrics.New(prometheus.NewRegistry())
				q := job.New(workers, gh, 1, m)
				client := fake.NewClientset()
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				var conflict atomic.Bool
				client.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
					if conflict.Swap(false) {
						return true, nil, errors.New("stale renewal")
					}
					return false, nil, nil
				})
				var terms atomic.Int32
				go leader.Run(ctx, client.CoordinationV1(), failoverNS, leader.Identity(""), m, func(term context.Context) {
					terms.Add(1)
					cmd.RunTerm(term, q, gh, func(ctx context.Context) { workers.wait(ctx, workers.sweep) })
				})
				synctest.Wait()
				leases := client.CoordinationV1().Leases(failoverNS)
				lease, err := leases.Get(ctx, "renovate-server", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				next := "successor"
				lease.Spec.HolderIdentity = &next
				if _, err := leases.Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				conflict.Store(true)
				time.Sleep(1500 * time.Millisecond)
				synctest.Wait()
				client.ClearActions()
				gates := map[string]chan struct{}{"watch": workers.watch, "revocations": workers.revoke, "sweep": workers.sweep}
				for id, gate := range gates {
					if id != last {
						close(gate)
					}
				}
				if workers.stopped.Load() != 3 {
					t.Error("successor did not cancel every worker immediately")
				}
				time.Sleep(24 * time.Second)
				synctest.Wait()
				current, err := leases.Get(ctx, lease.Name, metav1.GetOptions{})
				if err != nil || *current.Spec.HolderIdentity != next || terms.Load() != 1 {
					t.Error("rejoined or changed the successor lease before workers stopped")
				}
				for _, action := range client.Actions() {
					if action.GetVerb() != "get" {
						t.Errorf("unexpected %s on successor Lease", action.GetVerb())
					}
				}
				close(gates[last])
				time.Sleep(24 * time.Second)
				synctest.Wait()
				if terms.Load() != 2 {
					t.Error("did not rejoin after workers returned and lease expired")
				}
			})
		})
	}
}
