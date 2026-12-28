package cmd

import (
	"context"
	"errors"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
	"github.com/prometheus/client_golang/prometheus"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

func KubernetesLimiters(config *rest.Config, m *metrics.Metrics) (jobs, watch, secrets, leases, cursor flowcontrol.RateLimiter, err error) {
	clients, err := newKubernetesClients(config, m)
	if err != nil {
		return nil, nil, nil, nil, nil, err
	}
	return clients.jobs.RESTClient().GetRateLimiter(), clients.watch.RESTClient().GetRateLimiter(),
		clients.secrets.RESTClient().GetRateLimiter(), clients.leases.RESTClient().GetRateLimiter(),
		clients.cursor.RESTClient().GetRateLimiter(), nil
}

func KubernetesCursorClient(config *rest.Config, m *metrics.Metrics) (coordinationclient.CoordinationV1Interface, error) {
	clients, err := newKubernetesClients(config, m)
	return clients.cursor, err
}

func OpenHostQueue(ctx context.Context, cfg *config.Config, gh *github.Client, m *metrics.Metrics) error {
	p := &provider{issuer: gh, platform: github.Platform(cfg.GitHub.Endpoint), names: github.Names(), valid: github.Names().Valid}
	if gh != nil {
		p.retries = gh
	}
	p.binding = vcs.NewBinding(p.platform, "1", true)
	q, err := newHostQueue(ctx, cfg, p, m)
	if err != nil {
		return err
	}
	return q.bindOnce(ctx)
}

func ForgeQueue(ctx context.Context, cfg *config.Config, manual bool) (*job.Controller, error) {
	m := metrics.New(prometheus.NewRegistry())
	p, err := selectProvider(ctx, cfg, manual, m)
	if err != nil {
		return nil, err
	}
	q, err := newQueue(ctx, cfg, p, m)
	if err != nil {
		return nil, err
	}
	if !manual {
		if err := q.bindOnce(ctx); err != nil {
			return nil, err
		}
	}
	return q.Controller, nil
}

func RunTerm(ctx context.Context, q *job.Controller, gh *github.Client, scheduled func(context.Context)) {
	runTerm(ctx, q, gh, scheduled)
}

func ResolvePrincipal(ctx context.Context, lookup func(context.Context) (int64, error)) (string, error) {
	p := &provider{principal: lookup}
	var binding vcs.Binding
	q := jobQueue{bind: func(ctx context.Context) error {
		var err error
		binding, err = p.resolveBinding(ctx)
		return err
	}}
	err := q.awaitBinding(ctx)
	return binding.Principal, err
}

func Permanent(err error) bool { return errors.Is(err, errPermanentProvider) }

type Selection struct {
	vcs.Platform
	Allowed   func(string) bool
	Principal string
	Timeout   time.Duration
	Ready     bool
}

func Select(ctx context.Context, cfg *config.Config, manual bool) (Selection, error) {
	return SelectWithMetrics(ctx, cfg, manual, nil)
}

func SelectWithMetrics(ctx context.Context, cfg *config.Config, manual bool, m providerMetrics) (Selection, error) {
	p, err := selectProvider(ctx, cfg, manual, m)
	if err != nil {
		return Selection{}, err
	}
	b, err := p.resolveBinding(ctx)
	if err != nil {
		return Selection{}, err
	}
	return Selection{p.platform, p.valid, b.Principal, p.timeout, p.issuer != nil && p.lister != nil && p.decoder != nil && p.retries == nil}, nil
}
