//go:build linux || darwin

package cmd_test

import (
	"testing"

	"github.com/USA-RedDragon/renod/cmd"
	"github.com/USA-RedDragon/renod/internal/config"
	"github.com/USA-RedDragon/renod/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

func bindHost(t *testing.T, env map[string]string) {
	t.Helper()
	var cfg config.Config
	cfg.GitHub.Endpoint = offlineAPI
	cfg.Jobs.Runner = env["JOBS_RUNNER"]
	cfg.Jobs.StateDir = env["JOBS_STATE_DIR"]
	cfg.Jobs.Docker.Socket = env["JOBS_DOCKER_SOCKET"]
	if err := cmd.OpenHostQueue(t.Context(), &cfg, nil, metrics.New(prometheus.NewRegistry())); err != nil {
		t.Fatal(err)
	}
}
