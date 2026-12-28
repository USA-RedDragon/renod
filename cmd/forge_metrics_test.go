package cmd_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestForgeRequestMetrics(t *testing.T) {
	t.Parallel()
	for _, provider := range []string{config.ProviderGitea, config.ProviderForgejo} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			reg := prometheus.NewRegistry()
			m := metrics.New(reg)
			for _, tc := range []struct {
				status  int
				limited bool
				outcome string
			}{{200, false, "success"}, {401, false, "client_error"}, {403, false, "client_error"}, {403, true, "rate_limited"}, {429, false, "rate_limited"}, {503, false, "server_error"}, {0, false, "transport_error"}} {
				s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("X-RateLimit-Remaining", "42")
					if tc.limited {
						w.Header().Set("Retry-After", "2")
					}
					w.WriteHeader(tc.status)
					writeJobResponse(t, w, `{"id":42}`)
				}))
				f := config.Forge{Endpoint: s.URL, Token: "fixture", CAFile: forgeCA(t, s)}
				if tc.status == 0 {
					s.Close()
				}
				metric := m.VCSAPIRequests.WithLabelValues(provider, tc.outcome)
				before := testutil.ToFloat64(metric)
				_, err := cmd.SelectWithMetrics(t.Context(), &config.Config{Provider: provider, Gitea: f, Forgejo: f}, false, m)
				s.Close()
				if (err == nil) != (tc.status == 200) {
					t.Errorf("status %d: %v", tc.status, err)
				}
				if testutil.ToFloat64(metric) != before+1 {
					t.Errorf("expected one %s request for %d", tc.outcome, tc.status)
				}
			}
			if testutil.CollectAndCount(m.GitHubRateLimitRemaining) != 0 || testutil.CollectAndCount(m.VCSAPIRequests) != 5 {
				t.Fatal("unexpected quota or request series")
			}
		})
	}
}
