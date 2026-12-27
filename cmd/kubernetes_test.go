package cmd_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

func TestJobClientRate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		jobs, _, _, _, _, err := cmd.KubernetesLimiters(&rest.Config{Host: "https://example.org"}, metrics.New(prometheus.NewRegistry()))
		if err != nil {
			t.Fatal(err)
		}
		if got := jobs.QPS(); got != 20 {
			t.Errorf("Job requests per second = %g; want 20", got)
		}
		exhaustBurst(t, jobs)
		time.Sleep(time.Second / 20)
		if !jobs.TryAccept() {
			t.Error("Job client did not refill within 50 ms")
		}
	})
}

func TestLeaseClientIndependentOfJobTraffic(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := &rest.Config{Host: "https://example.org", QPS: 12, Burst: 10, RateLimiter: flowcontrol.NewTokenBucketRateLimiter(12, 10)}
		jobs, watch, secrets, leases, cursor, err := cmd.KubernetesLimiters(cfg, metrics.New(prometheus.NewRegistry()))
		if err != nil {
			t.Fatal(err)
		}
		exhaustBurst(t, jobs)
		for name, limiter := range map[string]flowcontrol.RateLimiter{
			"secrets": secrets, "job watch": watch, "start cursor": cursor, "election": leases,
		} {
			if got := limiter.QPS(); got != 5 {
				t.Errorf("%s requests per second = %g; want 5", name, got)
			}
			exhaustBurst(t, limiter)
		}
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
