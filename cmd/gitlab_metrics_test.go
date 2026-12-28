package cmd_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestGitLabRequestMetrics(t *testing.T) {
	t.Parallel()
	const clientError, rateLimited = "client_error", "rate_limited"
	for _, tc := range []struct {
		status int
		quota  bool
		label  string
	}{
		{http.StatusOK, false, "success"},
		{http.StatusUnauthorized, false, clientError},
		{http.StatusForbidden, false, clientError},
		{http.StatusForbidden, true, rateLimited},
		{http.StatusTooManyRequests, false, rateLimited},
		{http.StatusServiceUnavailable, false, "server_error"},
		{0, false, "transport_error"},
	} {
		t.Run(fmt.Sprintf("%d/%s", tc.status, tc.label), func(t *testing.T) {
			t.Parallel()
			var calls atomic.Int32
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.quota {
					w.Header().Set("Retry-After", "60")
				}
				switch r.Method + " " + r.URL.Path {
				case "GET /api/v4/user":
					writeJobResponse(t, w, `{"id":51}`)
				case "GET /api/v4/projects":
					writeJobResponse(t, w, `[{"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main","archived":false}]`)
				case "POST /api/graphql":
					w.WriteHeader(tc.status)
					writeJobResponse(t, w, `{"data":{"p0":{"fullPath":"example-org/team/library","isForked":false}}}`)
				default:
					t.Errorf("unexpected GitLab API path: %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(s.Close)
			cfg := &config.Config{Provider: config.ProviderGitLab, GitLab: config.GitLab{
				Endpoint: s.URL + "/api/v4/", Token: gitLabWorkerToken, CAFile: forgeCA(t, s), WebhookMode: config.GitLabWebhookDisabled,
			}}
			if tc.status == 0 {
				s.Close()
			}
			m := metrics.New(prometheus.NewRegistry())
			list, err := cmd.GitLabListerForTest(t.Context(), cfg, m)
			if tc.status == 0 {
				if err == nil || !strings.Contains(err.Error(), "gitlab.endpoint") || strings.Contains(err.Error(), s.URL) || strings.Contains(err.Error(), gitLabWorkerToken) {
					t.Fatalf("transport error must identify the setting without exposing its value: %v", err)
				}
				if testutil.ToFloat64(m.VCSAPIRequests.WithLabelValues(gitlab.Name, tc.label)) != 1 {
					t.Error("transport outcome not observed")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if repos, err := list.Repositories(t.Context()); (err == nil) != (tc.status == http.StatusOK) || (len(repos) == 1) != (err == nil) {
				t.Fatalf("GitLab discovery: count %d, error %v", len(repos), err)
			}
			success, count := 2., 2
			if tc.status == http.StatusOK {
				success, count = 3, 1
			} else if testutil.ToFloat64(m.VCSAPIRequests.WithLabelValues(gitlab.Name, tc.label)) != 1 {
				t.Errorf("GraphQL outcome %s not observed", tc.label)
			}
			if tc.label == rateLimited {
				if _, err := list.Repositories(t.Context()); err == nil || testutil.ToFloat64(m.VCSAPIRequests.WithLabelValues(gitlab.Name, tc.label)) != 1 {
					t.Fatalf("cooldown should not count as a request: %v", err)
				}
			}
			if got := testutil.ToFloat64(m.VCSAPIRequests.WithLabelValues(gitlab.Name, "success")); got != success || calls.Load() != 3 {
				t.Errorf("success counter = %v, HTTP calls = %d; want %v and 3", got, calls.Load(), success)
			}
			if testutil.CollectAndCount(m.GitHubRateLimitRemaining) != 0 || testutil.CollectAndCount(m.VCSAPIRequests) != count {
				t.Error("unexpected quota or request series")
			}
		})
	}
}
