// Package cmd holds the commands of renovate-server.
package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes/leader"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/server"
	"github.com/USA-RedDragon/renovate-server/internal/sweep"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/lmittmann/tint"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/spf13/cobra"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	namespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	apiTimeout    = 30 * time.Second
)

var errNoNamespace = errors.New("kubernetes.namespace is required outside a pod")

// NewCommand returns the root command.
func NewCommand(version, commit string) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "renovate-server",
		Short:   "Run Renovate for selected repositories in Kubernetes, in containers or locally",
		Version: fmt.Sprintf("%s - %s", version, commit),
		Annotations: map[string]string{
			"version": version,
			"commit":  commit,
		},
		Args:              cobra.NoArgs,
		RunE:              runRoot,
		SilenceErrors:     true,
		SilenceUsage:      true,
		DisableAutoGenTag: true,
	}
	cmd.AddCommand(newRunCommand(), newSupervisorCommand(), newContainerCommand())
	return cmd
}

func loadConfig(cmd *cobra.Command) (*config.Config, error) {
	c, err := configulator.FromContext[config.Config](cmd.Context())
	if err != nil {
		return nil, fmt.Errorf("failed to get config from context: %w", err)
	}
	cfg, err := c.Load()
	if err != nil {
		return nil, fmt.Errorf("failed to load config: %w", err)
	}
	if err := checkWorkerConfig(cfg.Jobs.WorkerConfig, c.Report().File().Path); err != nil {
		return nil, err
	}
	setupLogger(cfg.LogLevel)
	return cfg, nil
}

func setupLogger(level config.LogLevel) {
	var l slog.Level
	switch level {
	case config.LogLevelDebug:
		l = slog.LevelDebug
	case config.LogLevelInfo:
		l = slog.LevelInfo
	case config.LogLevelWarn:
		l = slog.LevelWarn
	case config.LogLevelError:
		l = slog.LevelError
	}
	slog.SetDefault(slog.New(tint.NewTextHandler(os.Stderr, &tint.Options{Level: l})))
}

func namespace(cfg *config.Config) (string, error) {
	if cfg.Kubernetes.Namespace != "" {
		return cfg.Kubernetes.Namespace, nil
	}
	data, err := os.ReadFile(namespaceFile)
	if err != nil {
		return "", errNoNamespace
	}
	return strings.TrimSpace(string(data)), nil
}

type jobQueue struct {
	*job.Controller
	bind     func(context.Context) error
	lead     func(context.Context, func(context.Context))
	checkAPI func(context.Context) error
}

func newQueue(ctx context.Context, cfg *config.Config, p *provider, m *metrics.Metrics) (*jobQueue, error) {
	if cfg.Jobs.Runner == config.RunnerLocal || cfg.Jobs.Runner == config.RunnerDocker {
		return newHostQueue(ctx, cfg, p, m)
	}
	template, err := kubernetes.LoadTemplate(cfg.Jobs.Template, p.platform)
	if err != nil {
		return nil, err
	}
	ns, err := namespace(cfg)
	if err != nil {
		return nil, err
	}
	restConfig, err := clientcmd.BuildConfigFromFlags("", cfg.Kubernetes.Kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to configure the Kubernetes client: %w", err)
	}
	clients, err := newKubernetesClients(restConfig, m)
	if err != nil {
		return nil, err
	}
	backend := kubernetes.New(clients.jobs.Jobs(ns), clients.watch.Jobs(ns), clients.secrets.Secrets(ns), clients.cursor.Leases(ns), template, p.issuer)
	bind := func(ctx context.Context) error {
		binding, err := p.resolveBinding(ctx)
		if err != nil {
			return err
		}
		return backend.Bind(ctx, binding, p.names)
	}
	if p.retries != nil {
		p.retries.SetReleaseStore(backend)
	}
	q := &jobQueue{
		bind:       bind,
		Controller: job.NewWithValidation(backend, p.issuer, cfg.Jobs.Concurrency, m, p.valid),
		lead: func(ctx context.Context, work func(context.Context)) {
			identity := leader.Identity(os.Getenv("POD_UID"))
			leader.Run(ctx, clients.leases, ns, identity, m, func(term context.Context) {
				backend.BeginTerm(identity)
				work(term)
			})
		},
		checkAPI: backend.CheckAPI,
	}
	if p.issuer == nil {
		if err := q.bindOnce(ctx); err != nil {
			return nil, err
		}
	}
	return q, nil
}

func enqueueFor(q *jobQueue, trigger queue.Trigger) func(context.Context, string) error {
	return func(ctx context.Context, fullName string) error {
		_, err := q.Enqueue(ctx, fullName, trigger)
		return err
	}
}

func runRoot(cmd *cobra.Command, _ []string) error {
	cfg, err := loadConfig(cmd)
	if err != nil {
		return err
	}
	slog.Info("renovate-server", "version", cmd.Annotations["version"], "commit", cmd.Annotations["commit"])

	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := metrics.New(registry)
	p, err := selectProvider(cmd.Context(), cfg, false, m)
	if err != nil {
		return err
	}
	q, err := newQueue(cmd.Context(), cfg, p, m)
	if err != nil {
		return err
	}
	var bound atomic.Bool
	hook := readyWebhook(p, enqueueFor(q, queue.TriggerWebhook), m, bound.Load)
	srv := server.New(cfg.HTTP.Bind, cfg.HTTP.Port, hook, registry, func(ctx context.Context) error {
		if !bound.Load() {
			return errors.New("queue not ready")
		}
		return q.checkAPI(ctx)
	})
	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var background sync.WaitGroup
	var bindErr error
	background.Go(func() {
		if err := q.awaitBinding(ctx); err != nil {
			if ctx.Err() == nil {
				bindErr = err
				stop()
			}
			return
		}
		bound.Store(true)
		if p.retries != nil {
			background.Go(func() { p.retries.RunLocalRetries(ctx) })
		}
		q.lead(ctx, func(term context.Context) {
			var scheduled func(context.Context)
			if cfg.Schedule.Enabled {
				sweeper := sweep.New(p.lister, p.filter, enqueueFor(q, queue.TriggerSchedule), m)
				scheduled = func(ctx context.Context) { sweeper.Run(ctx, cfg.Schedule.Interval) }
			}
			runTerm(term, q.Controller, p.retries, scheduled)
		})
	})
	err = srv.Run(ctx, 5*time.Second, 10*time.Second)
	stop()
	background.Wait()
	if p.retries != nil {
		p.retries.Drain(context.WithoutCancel(ctx))
	}
	slog.Info("Stopped")
	return errors.Join(err, bindErr)
}

func readyWebhook(p *provider, enqueue webhook.EnqueueFunc, m *metrics.Metrics, ready func() bool) http.Handler {
	if p.decoder == nil {
		return http.NotFoundHandler()
	}
	hook := webhook.NewWithTimeout(p.decoder, enqueue, m, p.timeout)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !ready() {
			http.Error(w, "queue not ready", http.StatusServiceUnavailable)
			return
		}
		hook.ServeHTTP(w, r)
	})
}

func (q *jobQueue) awaitBinding(ctx context.Context) error {
	for delay := time.Second; ; delay = min(2*delay, apiTimeout) {
		err := q.bindOnce(ctx)
		if err == nil || errors.Is(err, kubernetes.ErrForeign) || errors.Is(err, host.ErrForeign) || errors.Is(err, host.ErrIdentity) || errors.Is(err, errPermanentProvider) {
			return err
		}
		if ctx.Err() == nil {
			slog.Warn("Cannot bind queue; retrying", "error", err, "delay", delay)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (q *jobQueue) bindOnce(ctx context.Context) error {
	attempt, cancel := context.WithTimeout(ctx, apiTimeout)
	defer cancel()
	return q.bind(attempt)
}

func runTerm(term context.Context, q *job.Controller, retry retries, scheduled func(context.Context)) {
	var workers sync.WaitGroup
	if retry != nil {
		workers.Go(func() { retry.RunRevocations(term) })
	}
	if scheduled != nil {
		workers.Go(func() { scheduled(term) })
	}
	q.Run(term, func(err error) {
		if err != nil {
			slog.Error("Queue pass failed", "error", err)
		}
	})
	workers.Wait()
}
