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
	"syscall"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes/leader"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/server"
	"github.com/USA-RedDragon/renovate-server/internal/sweep"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/lmittmann/tint"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/spf13/cobra"
	clientgo "k8s.io/client-go/kubernetes"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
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
		Short:   "Run Renovate in Kubernetes Jobs for the repositories of a GitHub App",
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
	cmd.AddCommand(newRunCommand())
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
	lead     func(context.Context, func(context.Context))
	checkAPI func(context.Context) error
}

func newQueue(cfg *config.Config, tokens *github.Client, m *metrics.Metrics) (*jobQueue, error) {
	template, err := kubernetes.LoadTemplate(cfg.Jobs.Template, github.Platform(cfg.GitHub.Endpoint))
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
	// Allow the reflector's 5-10 minute watch plus a minute for the server to close it.
	restConfig.Timeout = 11 * time.Minute
	watchClient, err := batchclient.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the Job watch client: %w", err)
	}
	restConfig.Timeout = apiTimeout
	client, err := clientgo.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create the Kubernetes client: %w", err)
	}
	backend := kubernetes.New(client, ns, watchClient.Jobs(ns), template, tokens)
	return &jobQueue{
		Controller: job.New(backend, tokens, cfg.Jobs.Concurrency, m),
		lead: func(ctx context.Context, work func(context.Context)) {
			leader.Run(ctx, client.CoordinationV1(), ns, m, work)
		},
		checkAPI: backend.CheckAPI,
	}, nil
}

func newGitHub(cfg *config.Config) (*github.Client, error) {
	return github.New(cfg.GitHub.Endpoint, cfg.GitHub.AppID, cfg.GitHub.PrivateKey, &http.Client{Timeout: apiTimeout})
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
	gh, err := newGitHub(cfg)
	if err != nil {
		return err
	}
	q, err := newQueue(cfg, gh, m)
	if err != nil {
		return err
	}
	f := filter.New(cfg.Repositories, cfg.Forks)
	hook := webhook.New(&github.Webhook{
		Secret: []byte(cfg.GitHub.WebhookSecret), Filter: f, List: gh.InstallationRepositories,
		AppBotID: gh.AppBotID, IgnoreBots: cfg.GitHub.IgnoreBots,
	}, enqueueFor(q, queue.TriggerWebhook), m)
	srv := server.New(cfg.HTTP.Bind, cfg.HTTP.Port, hook, registry, q.checkAPI)

	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	var background sync.WaitGroup
	background.Go(func() { gh.RunRevocations(ctx) })
	background.Go(func() {
		q.lead(ctx, func(term context.Context) {
			var workers sync.WaitGroup
			if cfg.Schedule.Enabled {
				sweeper := sweep.New(gh, f, enqueueFor(q, queue.TriggerSchedule), m)
				workers.Go(func() { sweeper.Run(term, cfg.Schedule.Interval) })
			}
			q.Run(term, func(err error) {
				if err != nil {
					slog.Error("Queue pass failed", "error", err)
				}
			})
			workers.Wait()
		})
	})
	err = srv.Run(ctx, 5*time.Second, 10*time.Second)
	stop()
	background.Wait()
	slog.Info("Stopped")
	return err
}
