package cmd_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

func TestJobClientRate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		jobs, _, _, _, err := cmd.KubernetesLimiters(&rest.Config{Host: "https://example.org"})
		if err != nil {
			t.Fatal(err)
		}
		if got := jobs.QPS(); got != 12 {
			t.Errorf("Job requests per second = %g; want 12", got)
		}
		exhaustBurst(t, jobs)
		time.Sleep(time.Second / 10)
		if !jobs.TryAccept() {
			t.Error("Job client did not refill within 100 ms")
		}
	})
}

func TestLeaseClientIndependentOfJobTraffic(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := &rest.Config{Host: "https://example.org", QPS: 12, Burst: 10, RateLimiter: flowcontrol.NewTokenBucketRateLimiter(12, 10)}
		jobs, watch, secrets, leases, err := cmd.KubernetesLimiters(cfg)
		if err != nil {
			t.Fatal(err)
		}
		exhaustBurst(t, jobs)
		exhaustBurst(t, secrets)
		exhaustBurst(t, watch)
		if got := leases.QPS(); got != 5 {
			t.Errorf("Lease requests per second = %g; want 5", got)
		}
		exhaustBurst(t, leases)
	})
}

func exhaustBurst(t *testing.T, limiter flowcontrol.RateLimiter) {
	t.Helper()
	for i := range 10 {
		if !limiter.TryAccept() {
			t.Fatalf("throttled after %d requests with no time elapsed; want burst of 10", i)
		}
	}
	if limiter.TryAccept() {
		t.Fatal("allowed more than 10 requests with no time elapsed")
	}
}
