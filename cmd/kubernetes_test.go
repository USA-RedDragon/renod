package cmd_test

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func TestKubernetesStartCursorObservesLeaseRequest(t *testing.T) {
	t.Parallel()
	const namespace, lease = "example-org", "start-cursor"
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/apis/coordination.k8s.io/v1/namespaces/"+namespace+"/leases/"+lease {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"coordination.k8s.io/v1","kind":"Lease"}`))
	}))
	t.Cleanup(server.Close)
	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	cursor, err := cmd.KubernetesCursorClient(&rest.Config{Host: server.URL}, m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cursor.Leases(namespace).Get(t.Context(), lease, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("cursor HTTP requests = %d; want 1", got)
	}
	if got := testutil.ToFloat64(m.KubernetesAPIRequests.WithLabelValues("leases", "get", "success")); got != 1 {
		t.Errorf("observed cursor Lease GETs = %g; want 1", got)
	}
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == "renovate_server_kubernetes_client_throttle_duration_seconds" {
			if got := family.GetMetric()[0].GetHistogram().GetSampleCount(); got != 1 {
				t.Errorf("observed cursor throttling samples = %d; want 1", got)
			}
			return
		}
	}
	t.Error("missing Kubernetes throttle histogram")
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
