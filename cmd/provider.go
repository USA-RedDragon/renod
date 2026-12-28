package cmd

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/forgeapi"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/forgejo"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitea"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
)

type providerMetrics interface {
	github.Observer
	forgeapi.Observer
}

type issuer interface {
	vcs.Credentials
	vcs.CredentialCleanup
}

type retries interface {
	SetReleaseStore(vcs.ReleaseStore)
	RunLocalRetries(context.Context)
	RunRevocations(context.Context)
	Drain(context.Context)
}

var errPermanentProvider = errors.New("invalid provider identity")

type provider struct {
	principal func(context.Context) (int64, error)
	platform  vcs.Platform
	names     vcs.Names
	binding   vcs.Binding
	filter    *filter.Filter
	valid     func(string) bool
	issuer    issuer
	lister    vcs.Lister
	decoder   vcs.Decoder
	timeout   time.Duration
	retries   retries
}

func selectProvider(ctx context.Context, cfg *config.Config, manual bool, m providerMetrics) (*provider, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch cfg.Provider {
	case config.ProviderGitea:
		return forgeProvider(cfg, manual, cfg.Gitea, gitea.Protocol(), m)
	case config.ProviderForgejo:
		return forgeProvider(cfg, manual, cfg.Forgejo, forgejo.Protocol(), m)
	case config.ProviderGitHub:
		return githubProvider(cfg, manual, m)
	case config.ProviderGitLab:
		return gitLabProvider(cfg, manual, m)
	default:
		return nil, config.ErrInvalidProvider
	}
}

func githubProvider(cfg *config.Config, manual bool, m providerMetrics) (*provider, error) {
	g := cfg.GitHub
	platform := github.Platform(g.Endpoint)
	names := github.Names()
	p := &provider{platform: platform, names: names, binding: vcs.NewBinding(platform, strconv.FormatInt(g.AppID, 10), true),
		filter: filter.NewWithNames(cfg.Repositories, cfg.Forks, names), valid: names.Valid}
	if manual {
		return p, nil
	}
	client, err := github.NewWithMetrics(g.Endpoint, g.AppID, g.PrivateKey, &http.Client{Timeout: apiTimeout}, m)
	if err != nil {
		return nil, err
	}
	p.issuer, p.lister, p.retries = client, client, client
	p.decoder = &github.Webhook{Secret: []byte(g.WebhookSecret), Filter: p.filter, List: client.InstallationRepositories, AppBotID: client.AppBotID, IgnoreBots: g.IgnoreBots}
	return p, nil
}

func (p *provider) resolveBinding(ctx context.Context) (vcs.Binding, error) {
	b := p.binding
	if p.principal != nil {
		id, err := p.principal(ctx)
		if err != nil {
			return vcs.Binding{}, fmt.Errorf("identify provider account: %w", err)
		}
		if id <= 0 {
			return vcs.Binding{}, errPermanentProvider
		}
		b.Principal = strconv.FormatInt(id, 10)
	}
	return b, nil
}
