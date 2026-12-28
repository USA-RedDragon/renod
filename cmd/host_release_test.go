//go:build linux

package cmd_test

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
)

func TestHostDiscardRestart(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{config.RunnerLocal, config.RunnerDocker} {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			var cfg config.Config
			cfg.Jobs.Runner = backend
			cfg.Jobs.StateDir = filepath.Join(dir, "state")
			cfg.Jobs.Docker.Socket = filepath.Join(dir, "offline")
			var calls atomic.Int32
			open := func() *github.Client {
				gh := metricsRevoker(t, prometheus.NewRegistry(), func(r *http.Request) (*http.Response, error) {
					if r.Method != http.MethodDelete || r.URL.Path != "/installation/token" || r.Header.Get("Authorization") != "Bearer example-unused" {
						t.Error("wrong release request")
					}
					w := httptest.NewRecorder()
					if calls.Add(1) == 1 {
						w.WriteHeader(http.StatusServiceUnavailable)
					} else {
						w.WriteHeader(http.StatusNoContent)
					}
					return w.Result(), nil
				})
				if err := cmd.OpenHostQueue(t.Context(), &cfg, gh, metrics.New(prometheus.NewRegistry())); err != nil {
					t.Fatal(err)
				}
				return gh
			}
			open().DiscardToken(t.Context(), "example-unused")
			open().RetryRevocations(t.Context())
			open().RetryRevocations(t.Context())
			if calls.Load() != 2 {
				t.Fatalf("got %d attempts, want failure then one successful restart retry", calls.Load())
			}
		})
	}
}
