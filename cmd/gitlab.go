package cmd

import (
	"fmt"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
)

const gitLabDeliveryTimeout = 6 * time.Second

func gitLabProvider(cfg *config.Config, manual bool, m gitlab.Observer) (*provider, error) {
	settings := cfg.GitLab
	platform, err := gitlab.Platform(settings.Endpoint)
	if err != nil {
		return nil, err
	}
	names := gitlab.Names()
	f := filter.NewWithNames(cfg.Repositories, cfg.Forks, names)
	p := &provider{
		platform: platform, names: names, binding: vcs.NewBinding(platform, "", false),
		filter: f, valid: f.Allows, timeout: gitLabDeliveryTimeout,
	}
	if manual {
		return p, nil
	}
	client, err := gitlab.New(gitlab.Options{Endpoint: platform.Endpoint, Token: settings.Token, CAFile: settings.CAFile, ExcludeForks: !cfg.Forks, Observer: m})
	if err != nil {
		return nil, err
	}
	p.issuer, p.lister, p.principal = client, client, client.Principal
	if settings.WebhookMode != config.GitLabWebhookDisabled {
		p.decoder, err = gitlab.NewWebhook(client, gitlab.WebhookOptions{Mode: settings.WebhookMode, Secret: settings.WebhookSecret, Match: f.Match})
		if err != nil {
			return nil, fmt.Errorf("configure gitlab.webhook-secret: %w", err)
		}
	}
	return p, nil
}
