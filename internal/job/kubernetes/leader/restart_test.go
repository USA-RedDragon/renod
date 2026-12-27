package leader_test

import (
	"context"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes/leader"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestMixedLeaseDurations(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const old = "previous"
		previous := old
		duration := int32(15)
		stamp := metav1.NewMicroTime(time.Now().Add(-time.Hour))
		client := fake.NewClientset(&coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: "renovate-server", Namespace: namespace},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &previous, LeaseDurationSeconds: &duration, RenewTime: &stamp},
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go leader.Run(ctx, client.CoordinationV1(), namespace, leader.Identity(""), metrics.New(prometheus.NewRegistry()), func(ctx context.Context) { <-ctx.Done() })
		time.Sleep(14 * time.Second)
		synctest.Wait()
		if holder(t, client) != old {
			t.Fatal("ignored the prior holder's duration or trusted its clock")
		}
		time.Sleep(4 * time.Second)
		synctest.Wait()
		lease, err := client.CoordinationV1().Leases(namespace).Get(ctx, "renovate-server", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if *lease.Spec.HolderIdentity == old || *lease.Spec.LeaseDurationSeconds > 6 {
			t.Fatalf("did not acquire with a short lease: holder=%q, seconds=%d", *lease.Spec.HolderIdentity, *lease.Spec.LeaseDurationSeconds)
		}
	})
}

func TestRestartReclaimsOnlyItsPodLease(t *testing.T) {
	t.Parallel()
	const uid = "70d81dc1-9af0-4842-8003-a4e7f84d571f"
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	previous := host + "_" + uid
	for _, pod := range []string{uid, "", "96ac88ed-bc91-4c39-8706-47239c885432"} {
		synctest.Test(t, func(t *testing.T) {
			duration := int32(15)
			client := fake.NewClientset(&coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: "renovate-server", Namespace: namespace},
				Spec:       coordinationv1.LeaseSpec{HolderIdentity: &previous, LeaseDurationSeconds: &duration},
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			started := false
			go leader.Run(ctx, client.CoordinationV1(), namespace, leader.Identity(pod), metrics.New(prometheus.NewRegistry()), func(ctx context.Context) {
				started = true
				<-ctx.Done()
			})
			synctest.Wait()
			if started != (pod == uid) {
				t.Errorf("pod %q immediately reclaimed lease = %t", pod, started)
			}
		})
	}
}
