//go:build linux

package cmd_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
	"github.com/prometheus/client_golang/prometheus"
)

func TestHostGitLabLifecycle(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{config.RunnerLocal, config.RunnerDocker} {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			cfg := gitLabConfig(t, http.StatusOK)
			cfg.GitLab.WebhookMode = config.GitLabWebhookDisabled
			cfg.GitLab.WebhookSecret = ""
			cfg.Jobs.Runner = backend
			cfg.Jobs.StateDir = filepath.Join(t.TempDir(), "queue")
			cfg.Jobs.Docker.Socket = filepath.Join(cfg.Jobs.StateDir, "offline")
			ctx := t.Context()
			if _, err := cmd.ForgeQueue(ctx, cfg, false); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{gitLabRepo, strings.ToUpper(gitLabRepo)} {
				manual, err := cmd.ForgeQueue(ctx, cfg, true)
				if err != nil {
					t.Fatal(err)
				}
				want := queue.Queued
				if name != gitLabRepo {
					want = queue.AlreadyQueued
				}
				if got, err := manual.Enqueue(ctx, name, queue.TriggerManual); err != nil || got != want {
					t.Fatalf("enqueue: %v %v", got, err)
				}
			}
			exerciseGitLabAttempt(t, cfg)
		})
	}
}

func exerciseGitLabAttempt(t *testing.T, cfg *config.Config) {
	t.Helper()
	ctx := t.Context()
	store, err := host.Open(ctx, cfg.Jobs.StateDir, cfg.Jobs.Runner)
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := gitlab.New(gitlab.Options{Endpoint: cfg.GitLab.Endpoint, Token: cfg.GitLab.Token, CAFile: cfg.GitLab.CAFile})
	if err != nil {
		t.Fatal(err)
	}
	var claimed bool
	r := runner.New(store, runner.Spec{Concurrency: 1}, issuer, func(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
		exec, err := ticket.Claim(ctx, store)
		if err != nil {
			return err
		}
		if exec.Repository != gitLabRepo || exec.Platform.Name != gitlab.Name || exec.Platform.Endpoint != cfg.GitLab.Endpoint || exec.Credential.Value != gitLabWorkerToken || (len(exec.External) > 0) != (cfg.Jobs.Runner == config.RunnerDocker) {
			t.Error("lost nested project, platform, settings or credential")
		}
		claimed = true
		return ticket.Finish(ctx, store, false)
	})
	q := job.NewWithValidation(r, issuer, 1, metrics.New(prometheus.NewRegistry()), gitlab.Names().Valid)
	for range 2 {
		if err := q.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if runs, err := r.List(ctx); err != nil || !claimed || len(runs) != 0 {
		t.Fatalf("attempt not collected: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cfg.Jobs.StateDir, "releases.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unexpected GitLab revocation record")
	}
}
