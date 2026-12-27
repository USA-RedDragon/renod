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
		m := metrics.New(prometheus.NewRegistry())
		go leader.Run(ctx, client.CoordinationV1(), namespace, leader.Identity(""), m, func(ctx context.Context) { <-ctx.Done() })
		synctest.Wait()
		leases := client.CoordinationV1().Leases(namespace)
		lease, err := leases.Get(ctx, "renovate-server", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		next := "another-replica"
		lease.Spec.HolderIdentity = &next
		if _, err := leases.Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		stale.Store(true)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if testutil.ToFloat64(m.Leader) != 0 || holder(t, client) != next {
			t.Fatal("kept working after observing a successor")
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
