package cmd_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
)

func TestGitLabStartupWaitsForIdentity(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		refused bool
	}{{"unreachable API", false}, {"refused token", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var available atomic.Bool
			var failed, identified, bound, elected atomic.Int32
			forge := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/api/v4/user" || r.Header.Get("Private-Token") != gitLabWorkerToken {
					t.Error("unexpected GitLab startup API call")
					http.NotFound(w, r)
					return
				}
				if !available.Load() {
					failed.Add(1)
					if !tc.refused {
						panic(http.ErrAbortHandler)
					}
					http.Error(w, gitLabWorkerToken, http.StatusUnauthorized)
					return
				}
				identified.Add(1)
				writeJobResponse(t, w, `{"id":51}`)
			}))
			t.Cleanup(forge.Close)
			endpoint := forge.URL + "/api/v4/"
			platform, err := gitlab.Platform(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/secrets/renovate-server-provider"):
					if identified.Load() == 0 {
						t.Error("queue binding attempted before GitLab identity was available")
					}
					bound.Add(1)
					writeBinding(t, w, vcs.NewBinding(platform, "51", false))
				case r.URL.Path == leasePath:
					if bound.Load() == 0 {
						t.Error("election started before provider binding")
					}
					elected.Add(1)
					writeJobResponse(t, w, heldLease)
				case r.URL.Path == jobsPath && r.URL.Query().Get("limit") == "1":
					writeJobResponse(t, w, emptyJobs)
				default:
					t.Errorf("unexpected Kubernetes request: %s %s", r.Method, r.URL.RequestURI())
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(kube.Close)
			var lc net.ListenConfig
			listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			addr := listener.Addr().String()
			if err := listener.Close(); err != nil {
				t.Fatal(err)
			}
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				t.Fatal(err)
			}
			root := command(t, kube.URL, map[string]string{
				"PROVIDER": config.ProviderGitLab, "GITLAB_ENDPOINT": endpoint, "GITLAB_TOKEN": gitLabWorkerToken,
				"GITLAB_CA_FILE": forgeCA(t, forge), "GITLAB_WEBHOOK_MODE": gitlab.WebhookToken, "GITLAB_WEBHOOK_SECRET": gitLabWebhookSecret,
				"HTTP_BIND": host, "HTTP_PORT": port, "REPOSITORIES": gitLabRepo,
			})
			ctx, cancel := context.WithCancel(root.Context())
			done := make(chan error, 1)
			go func() { done <- root.ExecuteContext(ctx) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			awaitGitLabProbe(ctx, t, func() bool {
				return failed.Load() > 0 && gitLabProbe(ctx, addr, http.MethodGet, "/healthz") == http.StatusOK
			})
			if gitLabProbe(ctx, addr, http.MethodGet, "/readyz") != http.StatusServiceUnavailable || gitLabProbe(ctx, addr, http.MethodPost, "/webhook") != http.StatusServiceUnavailable || bound.Load() != 0 || elected.Load() != 0 {
				t.Fatal("startup failure must leave the listener healthy but block readiness, webhooks and election")
			}
			available.Store(true)
			awaitGitLabProbe(ctx, t, func() bool {
				return identified.Load() > 0 && elected.Load() > 0 && gitLabProbe(ctx, addr, http.MethodGet, "/readyz") == http.StatusOK
			})
		})
	}
}

func awaitGitLabProbe(ctx context.Context, t *testing.T, condition func() bool) {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal("GitLab startup did not transition before the deadline")
		case <-ticker.C:
		}
	}
}

func gitLabProbe(ctx context.Context, addr, method, path string) int {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr+path, http.NoBody)
	if err != nil {
		return 0
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}
