package cmd

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/USA-RedDragon/renod/internal/config"
	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/docker"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
	"github.com/USA-RedDragon/renod/internal/job/local"
	"github.com/USA-RedDragon/renod/internal/metrics"
	"github.com/spf13/cobra"
)

// ExitCode converts a confirmed private worker result into its process exit code.
func ExitCode(args []string, err error) int {
	if len(args) == 1 && args[0] == docker.WorkerCommand {
		return docker.WorkerExitCode(err)
	}
	return 1
}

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

func newHostQueue(ctx context.Context, cfg *config.Config, p *provider, m *metrics.Metrics) (*jobQueue, error) {
	q := new(jobQueue)
	q.bind = func(ctx context.Context) error {
		b, err := p.resolveBinding(ctx)
		if err != nil {
			return err
		}
		store, err := host.OpenBound(ctx, cfg.Jobs.StateDir, cfg.Jobs.Runner, b, p.issuer == nil)
		if err != nil {
			return fmt.Errorf("open host queue (requires Linux or macOS and a private local directory): %w", err)
		}
		return q.useHost(store, cfg.Jobs, p, m)
	}
	if p.issuer == nil {
		if err := q.bindOnce(ctx); err != nil {
			return nil, err
		}
	}
	return q, nil
}

func (q *jobQueue) useHost(store *host.Store, jobs config.Jobs, p *provider, m *metrics.Metrics) error {
	if p.retries != nil {
		p.retries.SetReleaseStore(store)
	}
	platform := p.platform
	if jobs.Deadline != nil {
		platform.Deadline = *jobs.Deadline
	}
	spec := runner.Spec{
		Concurrency:      jobs.Concurrency,
		Platform:         platform,
		Command:          jobs.Command,
		Config:           jobs.WorkerConfig,
		Env:              jobs.Env,
		Retention:        jobs.Retention,
		RetryOnRateLimit: jobs.RetryOnRateLimit,
	}
	var backend job.Runner
	check := store.Check
	if jobs.Runner == config.RunnerDocker {
		containers, err := docker.New(store, jobs.StateDir, spec, jobs.Docker, p.issuer)
		if err != nil {
			return err
		}
		backend, check = containers, containers.Check
	} else {
		if spec.RetryOnRateLimit {
			if err := local.CheckNode(); err != nil {
				return fmt.Errorf("jobs.retry-on-rate-limit: %w", err)
			}
		}
		backend = runner.New(store, spec, p.issuer, local.Launch(jobs.StateDir))
	}
	q.Controller = job.NewWithValidation(backend, p.issuer, jobs.Concurrency, m, p.valid)
	q.lead = func(ctx context.Context, work func(context.Context)) { store.Lead(ctx, m, work) }
	q.checkAPI = check
	return nil
}
