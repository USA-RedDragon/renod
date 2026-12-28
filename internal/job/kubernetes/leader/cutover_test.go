package leader_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renod/internal/job/kubernetes/leader"
	"github.com/USA-RedDragon/renod/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestElectionIgnoresPreviousLease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const previousController = "renovate-server"
		client := fake.NewClientset()
		leases := client.CoordinationV1().Leases(namespace)
		old := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: previousController, Namespace: namespace},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: new("previous-replica"), LeaseDurationSeconds: new(int32(60)), RenewTime: new(metav1.NewMicroTime(time.Now()))}}
		stored, err := leases.Create(t.Context(), old, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		m := metrics.New(prometheus.NewRegistry())
		go leader.Run(ctx, client.CoordinationV1(), namespace, "new-replica", m, func(ctx context.Context) { <-ctx.Done() })
		synctest.Wait()
		if testutil.ToFloat64(m.Leader) != 1 {
			t.Fatal("old Lease blocked renod leader election")
		}
		if got := holder(t, client); got != "new-replica" {
			t.Fatalf("renod election holder = %q", got)
		}
		if got, err := leases.Get(ctx, previousController, metav1.GetOptions{}); err != nil || !equality.Semantic.DeepEqual(stored, got) {
			t.Fatalf("old election Lease changed: %v", err)
		}
	})
}
