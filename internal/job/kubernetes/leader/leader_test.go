package leader_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes/leader"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

const namespace = "renovate"

func holder(t *testing.T, client *fake.Clientset) string {
	t.Helper()
	lease, err := client.CoordinationV1().Leases(namespace).Get(t.Context(), "renovate-server", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return *lease.Spec.HolderIdentity
}

func TestHandoverWaitsForWorkers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		first, stopFirst := context.WithCancel(t.Context())
		defer stopFirst()
		second, stopSecond := context.WithCancel(t.Context())
		defer stopSecond()
		m := metrics.New(prometheus.NewRegistry())
		joined := make(chan struct{})
		go leader.Run(first, client.CoordinationV1(), namespace, leader.Identity(""), m, func(ctx context.Context) {
			m.Queued.Set(2)
			m.Running.Set(1)
			m.Repositories.Set(3)
			m.CredentialReleasesPending.Set(4)
			m.LastSuccessfulSweep.SetToCurrentTime()
			<-ctx.Done()
			<-joined
		})
		synctest.Wait()
		old := holder(t, client)
		if old == "" || testutil.ToFloat64(m.Leader) != 1 {
			t.Fatal("first replica not leading")
		}
		standby := metrics.New(prometheus.NewRegistry())
		go leader.Run(second, client.CoordinationV1(), namespace, leader.Identity(""), standby, func(ctx context.Context) { <-ctx.Done() })
		synctest.Wait()
		stopFirst()
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if holder(t, client) != old || testutil.ToFloat64(standby.Leader) != 0 {
			t.Fatal("lease released while workers were active")
		}
		close(joined)
		synctest.Wait()
		if holder(t, client) != "" {
			t.Fatal("lease not released after shutdown")
		}
		for _, g := range []prometheus.Gauge{m.Leader, m.Queued, m.Running, m.Repositories, m.CredentialReleasesPending} {
			if testutil.ToFloat64(g) != 0 {
				t.Error("a leadership gauge remained set after shutdown")
			}
		}
		if testutil.ToFloat64(m.LastSuccessfulSweep) == 0 || testutil.ToFloat64(standby.LastSuccessfulSweep) != 0 {
			t.Error("last local sweep should survive handover without carrying over to the next leader")
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if holder(t, client) == old || testutil.ToFloat64(standby.Leader) != 1 {
			t.Fatal("standby did not take over promptly")
		}
	})
}

func TestObservedHandoverStopsWorkImmediately(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		var stale atomic.Bool
		client.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
			if stale.Load() {
				return true, nil, errors.New("stale renewal")
			}
			return false, nil, nil
		})
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		drain, release := context.WithCancel(t.Context())
		defer release()
		m := metrics.New(prometheus.NewRegistry())
		queued := map[string]prometheus.Gauge{
			"queued": m.Queued, "running": m.Running, "repositories": m.Repositories,
			"credential releases": m.CredentialReleasesPending, "transient credential releases": m.TransientCredentialReleasesPending,
		}
		m.ConcurrencyLimit.Set(4)
		canceled := make(chan struct{})
		go leader.Run(ctx, client.CoordinationV1(), namespace, leader.Identity(""), m, func(ctx context.Context) {
			for _, g := range queued {
				g.Set(1)
			}
			m.LastSuccessfulSweep.SetToCurrentTime()
			<-ctx.Done()
			close(canceled)
			<-drain.Done()
		})
		synctest.Wait()
		if testutil.ToFloat64(m.Leader) != 1 {
			t.Fatal("first replica not leading")
		}
		lastSweep := testutil.ToFloat64(m.LastSuccessfulSweep)
		leases := client.CoordinationV1().Leases(namespace)
		lease, err := leases.Get(ctx, "renovate-server", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		next := "example-org-successor"
		lease.Spec.HolderIdentity = &next
		if _, err := leases.Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		stale.Store(true)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		select {
		case <-canceled:
		default:
			t.Fatal("work context not canceled after observing a successor")
		}
		if holder(t, client) != next {
			t.Fatal("successor lost the lease")
		}
		if got := testutil.ToFloat64(m.Leader); got != 0 {
			t.Errorf("leader gauge while old work drains = %g; want 0", got)
		}
		release()
		synctest.Wait()
		for name, g := range queued {
			if got := testutil.ToFloat64(g); got != 0 {
				t.Errorf("%s gauge after old work joined = %g; want 0", name, got)
			}
		}
		if got := testutil.ToFloat64(m.LastSuccessfulSweep); lastSweep == 0 || got != lastSweep {
			t.Errorf("last successful sweep = %g; want unchanged nonzero value %g", got, lastSweep)
		}
		if got := testutil.ToFloat64(m.ConcurrencyLimit); got != 4 {
			t.Errorf("concurrency limit = %g; want 4", got)
		}
	})
}

func TestLossCancelsWorkAndRejoins(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		client := fake.NewClientset()
		m := metrics.New(prometheus.NewRegistry())
		var unavailable atomic.Bool
		client.PrependReactor("update", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
			if unavailable.Load() {
				return true, nil, errors.New("unavailable")
			}
			return false, nil, nil
		})
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		var starts, stops atomic.Int32
		go leader.Run(ctx, client.CoordinationV1(), namespace, leader.Identity(""), m, func(ctx context.Context) {
			starts.Add(1)
			m.Running.Set(1)
			<-ctx.Done()
			stops.Add(1)
		})
		synctest.Wait()
		unavailable.Store(true)
		time.Sleep(12 * time.Second)
		synctest.Wait()
		if starts.Load() != 1 || stops.Load() != 1 || testutil.ToFloat64(m.Leader) != 0 || testutil.ToFloat64(m.Running) != 0 {
			t.Fatal("work did not stop on lease loss")
		}
		unavailable.Store(false)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if starts.Load() != 2 || stops.Load() != 1 || testutil.ToFloat64(m.Leader) != 1 {
			t.Fatal("did not rejoin the election")
		}
	})
}
