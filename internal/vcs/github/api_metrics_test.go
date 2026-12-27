package github_test

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	apiRequestsMetric = "renovate_server_vcs_api_requests_total"
	quotaMetric       = "renovate_server_github_rate_limit_remaining"
	remainingHeader   = "X-RateLimit-Remaining"
	outcomeSuccess    = "success"
	outcomeClient     = "client_error"
	outcomeServer     = "server_error"
	outcomeRateLimit  = "rate_limited"
	outcomeTransport  = "transport_error"
)

type sampleValue struct {
	found               bool
	counter, gauge, sum float64
	count               uint64
}

func metricSample(t testing.TB, reg *prometheus.Registry, name string, labels map[string]string) sampleValue {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, sample := range family.GetMetric() {
			got := make(map[string]string, len(sample.GetLabel()))
			for _, pair := range sample.GetLabel() {
				got[pair.GetName()] = pair.GetValue()
			}
			if maps.Equal(got, labels) {
				return sampleValue{
					found:   true,
					counter: sample.GetCounter().GetValue(),
					gauge:   sample.GetGauge().GetValue(),
					sum:     sample.GetHistogram().GetSampleSum(),
					count:   sample.GetHistogram().GetSampleCount(),
				}
			}
		}
	}
	return sampleValue{}
}

func requireCounter(t testing.TB, reg *prometheus.Registry, name string, labels map[string]string, want float64) {
	t.Helper()
	if got := metricSample(t, reg, name, labels).counter; got != want {
		t.Errorf("%s %v = %v, want %v", name, labels, got, want)
	}
}

func requireAPIRequests(t *testing.T, reg *prometheus.Registry, outcome string, want float64) {
	t.Helper()
	requireCounter(t, reg, apiRequestsMetric, map[string]string{"provider": "github", "outcome": outcome}, want)
}

func TestGitHubAPIRequestMetrics(t *testing.T) {
	t.Parallel()
	_, key := newKey(t)
	for _, tc := range []struct {
		name, remaining, retryAfter, body, outcome string
		status, count                              int
	}{
		{name: outcomeSuccess, status: http.StatusOK, body: `{"id":7,"token":"example"}`, outcome: outcomeSuccess, count: 2},
		{name: "client error", status: http.StatusNotFound, outcome: outcomeClient, count: 1},
		{name: "plain forbidden", status: http.StatusForbidden, outcome: outcomeClient, count: 1},
		{name: "server error", status: http.StatusBadGateway, outcome: outcomeServer, count: 1},
		{name: "rate limited", status: http.StatusTooManyRequests, outcome: outcomeRateLimit, count: 1},
		{name: "exhausted quota", status: http.StatusForbidden, remaining: "0", outcome: outcomeRateLimit, count: 1},
		{name: "retry after", status: http.StatusForbidden, retryAfter: "2", outcome: outcomeRateLimit, count: 1},
		{name: "secondary limit", status: http.StatusForbidden, body: `{"message":"You have exceeded a secondary rate limit."}`, outcome: outcomeRateLimit, count: 1},
		{name: "transport error", outcome: outcomeTransport, count: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reg := prometheus.NewRegistry()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(remainingHeader, tc.remaining)
				w.Header().Set("Retry-After", tc.retryAfter)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			t.Cleanup(srv.Close)
			httpClient := srv.Client()
			if tc.status == 0 {
				httpClient = &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
					return nil, errors.New("example transport failure")
				})}
			}
			c, err := github.NewWithMetrics(srv.URL, 42, key, httpClient, metrics.New(reg))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.RepositoryToken(t.Context(), "example-org/app"); (err == nil) != (tc.status == http.StatusOK) {
				t.Errorf("RepositoryToken error = %v for status %d", err, tc.status)
			}
			for _, outcome := range []string{outcomeSuccess, outcomeClient, outcomeServer, outcomeRateLimit, outcomeTransport} {
				var want float64
				if outcome == tc.outcome {
					want = float64(tc.count)
				}
				requireAPIRequests(t, reg, outcome, want)
			}
		})
	}
}

func TestGitHubQuotaMetrics(t *testing.T) {
	t.Parallel()
	const appScope = "app"
	const installationScope = "installation"
	app := map[string]string{"scope": appScope}
	reg := prometheus.NewRegistry()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == revokePath {
			switch r.Header.Get("Authorization") {
			case "Bearer no-header":
			case "Bearer invalid-header":
				w.Header().Set(remainingHeader, "-1")
			default:
				w.Header().Set(remainingHeader, "0")
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set(remainingHeader, "42")
		fmt.Fprint(w, `{"id":7,"token":"example"}`)
	}))
	t.Cleanup(srv.Close)
	_, key := newKey(t)
	c, err := github.NewWithMetrics(srv.URL, 42, key, srv.Client(), metrics.New(reg))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := c.RepositoryToken(ctx, "example-org/app"); err != nil {
		t.Fatal(err)
	}
	if got := metricSample(t, reg, quotaMetric, app).gauge; got != 42 {
		t.Errorf("app remaining quota = %v, want 42", got)
	}
	if err := c.RevokeToken(ctx, "no-header"); err != nil {
		t.Fatal(err)
	}
	installation := map[string]string{"scope": installationScope}
	if got := metricSample(t, reg, quotaMetric, installation); got.found {
		t.Errorf("installation quota reported without a header: %v", got)
	}
	for _, token := range []string{"example", "no-header", "invalid-header"} {
		if err := c.RevokeToken(ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	if got := metricSample(t, reg, quotaMetric, installation); got.found {
		t.Errorf("independent installation quotas must not be published as one gauge: %v", got)
	}
	if got := metricSample(t, reg, quotaMetric, app).gauge; got != 42 {
		t.Errorf("installation responses overwrote the app quota: %v", got)
	}
	requireAPIRequests(t, reg, outcomeSuccess, 6)
}
