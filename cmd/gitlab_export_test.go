package cmd

import (
	"context"
	"net/http"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
)

type GitLabProviderContract struct {
	Platform   vcs.Platform
	Binding    vcs.Binding
	Allows     func(string) bool
	Hook       http.Handler
	HasClient  bool
	HasRetries bool
}

func GitLabListerForTest(ctx context.Context, cfg *config.Config, m *metrics.Metrics) (vcs.Lister, error) {
	p, err := selectProvider(ctx, cfg, false, m)
	if err != nil {
		return nil, err
	}
	if _, err := p.resolveBinding(ctx); err != nil {
		return nil, err
	}
	return p.lister, nil
}

func SelectGitLabForTest(ctx context.Context, cfg *config.Config, manual, ready bool, enqueue webhook.EnqueueFunc) (GitLabProviderContract, error) {
	p, err := selectProvider(ctx, cfg, manual, nil)
	if err != nil {
		return GitLabProviderContract{}, err
	}
	binding, err := p.resolveBinding(ctx)
	if err != nil {
		return GitLabProviderContract{}, err
	}
	return GitLabProviderContract{
		Platform: p.platform, Binding: binding, Allows: p.valid,
		Hook:      readyWebhook(p, enqueue, metrics.New(prometheus.NewRegistry()), func() bool { return ready }),
		HasClient: p.issuer != nil && p.lister != nil, HasRetries: p.retries != nil,
	}, nil
}
