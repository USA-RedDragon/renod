package cmd

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

const unknownKubernetesOperation = "other"

func observeKubernetesTransport(cfg *rest.Config, m *metrics.Metrics) {
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper {
		return kubernetesTransport{next: next, requests: m.KubernetesAPIRequests}
	})
}

type kubernetesTransport struct {
	next     http.RoundTripper
	requests *prometheus.CounterVec
}

func (t kubernetesTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.next.RoundTrip(req)
	resource, verb := kubernetesOperation(req)
	t.requests.WithLabelValues(resource, verb, kubernetesOutcome(resp, err)).Inc()
	return resp, err
}

func kubernetesOperation(req *http.Request) (string, string) {
	_, namespaced, ok := strings.Cut(req.URL.Path, "/namespaces/")
	if !ok {
		return unknownKubernetesOperation, unknownKubernetesOperation
	}
	_, path, _ := strings.Cut(namespaced, "/")
	resource, _, single := strings.Cut(path, "/")
	switch resource {
	case "jobs", "secrets", "leases":
		return resource, kubernetesVerb(req, single)
	default:
		return unknownKubernetesOperation, unknownKubernetesOperation
	}
}

func kubernetesVerb(req *http.Request, single bool) string {
	switch req.Method {
	case http.MethodGet:
		if single {
			return "get"
		}
		for param := range strings.SplitSeq(req.URL.RawQuery, "&") {
			if param == "watch=true" {
				return "watch"
			}
		}
		return "list"
	case http.MethodPost:
		return "create"
	case http.MethodPatch:
		return "patch"
	case http.MethodPut:
		return "update"
	case http.MethodDelete:
		return "delete"
	default:
		return unknownKubernetesOperation
	}
}

func kubernetesOutcome(resp *http.Response, err error) string {
	switch {
	case err != nil || resp == nil:
		return "transport_error"
	case resp.StatusCode == http.StatusTooManyRequests:
		return "rate_limited"
	case resp.StatusCode >= http.StatusInternalServerError:
		return "server_error"
	case resp.StatusCode >= http.StatusBadRequest:
		return "client_error"
	default:
		return "success"
	}
}

func observeKubernetesThrottle(cfg rest.Config, duration prometheus.Observer) *rest.Config {
	limiter := cfg.RateLimiter
	if limiter == nil {
		if cfg.QPS < 0 {
			return &cfg
		}
		qps, burst := cfg.QPS, cfg.Burst
		if qps == 0 {
			qps = rest.DefaultQPS
		}
		if burst == 0 {
			burst = rest.DefaultBurst
		}
		limiter = flowcontrol.NewTokenBucketRateLimiter(qps, burst)
	}
	cfg.RateLimiter = kubernetesLimiter{RateLimiter: limiter, duration: duration}
	return &cfg
}

type kubernetesLimiter struct {
	flowcontrol.RateLimiter
	duration prometheus.Observer
}

func (l kubernetesLimiter) Wait(ctx context.Context) error {
	start := time.Now()
	err := l.RateLimiter.Wait(ctx)
	l.duration.Observe(time.Since(start).Seconds())
	return err
}
