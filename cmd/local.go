package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/docker"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/job/local"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/spf13/cobra"
)

func newContainerCommand() *cobra.Command {
	return &cobra.Command{Use: docker.WorkerCommand, Hidden: true, Args: cobra.NoArgs, RunE: func(_ *cobra.Command, _ []string) error { return docker.Worker() }}
}

func newSupervisorCommand() *cobra.Command {
	return &cobra.Command{Use: local.Supervisor, Hidden: true, Args: cobra.ExactArgs(3), RunE: func(_ *cobra.Command, args []string) error { return local.Supervise(args) }}
}

func checkWorkerConfig(worker, server string) error {
	if worker == "" {
		return nil
	}
	info, err := os.Stat(worker)
	if err != nil {
		return fmt.Errorf("jobs.worker-config: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("jobs.worker-config must be a regular file")
	}
	if server == "" {
		return nil
	}
	app, err := os.Stat(server)
	if err != nil {
		return err
	}
	if os.SameFile(app, info) {
		return errors.New("jobs.worker-config must not refer to the server configuration")
	}
	return nil
}

func bindInstallation(ctx context.Context, store *host.Store, app config.GitHub) error {
	const name = "installation"
	binding := fmt.Sprintf("github:%d:%s", app.AppID, app.Endpoint)
	return store.WithLock(ctx, func(root *os.Root) error {
		prior, err := host.Read(root, name)
		if errors.Is(err, os.ErrNotExist) {
			return host.Write(root, name, []byte(binding))
		}
		if err != nil {
			return err
		}
		if string(prior) != binding {
			return errors.New("jobs.state-dir belongs to another GitHub App or endpoint")
		}
		return nil
	})
}

func newHostQueue(ctx context.Context, cfg *config.Config, tokens *github.Client, m *metrics.Metrics) (*jobQueue, error) {
	jobs := cfg.Jobs
	store, err := host.Open(ctx, jobs.StateDir, jobs.Runner)
	if err != nil {
		return nil, fmt.Errorf("open host queue (requires Linux or macOS and a private local directory): %w", err)
	}
	if err := bindInstallation(ctx, store, cfg.GitHub); err != nil {
		return nil, err
	}
	if tokens != nil {
		tokens.SetReleaseStore(store)
	}
	platform := github.Platform(cfg.GitHub.Endpoint)
	if jobs.Deadline != nil {
		platform.Deadline = *jobs.Deadline
	}
	spec := runner.Spec{Concurrency: jobs.Concurrency, Platform: platform, Command: jobs.Command, Config: jobs.WorkerConfig, Env: jobs.Env, Retention: jobs.Retention}
	var backend job.Runner
	check := store.Check
	if jobs.Runner == config.RunnerDocker {
		containers, err := docker.New(store, jobs.StateDir, spec, jobs.Docker, tokens)
		if err != nil {
			return nil, err
		}
		backend, check = containers, containers.Check
	} else {
		backend = runner.New(store, spec, tokens, local.Launch(jobs.StateDir))
	}
	return &jobQueue{Controller: job.New(backend, tokens, jobs.Concurrency, m), lead: func(ctx context.Context, work func(context.Context)) { store.Lead(ctx, m, work) }, checkAPI: check}, nil
}
