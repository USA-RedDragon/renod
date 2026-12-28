//go:build linux || darwin

package cmd_test

import (
	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"testing"
)

func bindHost(t *testing.T, env map[string]string) {
	t.Helper()
	var cfg config.Config
	cfg.GitHub.Endpoint = "http://127.0.0.1:1"
	cfg.Jobs.Runner = env["JOBS_RUNNER"]
	cfg.Jobs.StateDir = env["JOBS_STATE_DIR"]
	cfg.Jobs.Docker.Socket = env["JOBS_DOCKER_SOCKET"]
	if err := cmd.OpenHostQueue(t.Context(), &cfg, nil, metrics.New(prometheus.NewRegistry())); err != nil {
		t.Fatal(err)
	}
}
