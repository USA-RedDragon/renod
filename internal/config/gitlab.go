package config

import (
	"errors"
	"net/url"
	"strings"

	"github.com/USA-RedDragon/configulator/v2"
)

const (
	// ProviderGitLab selects a GitLab project or group worker account.
	ProviderGitLab = "gitlab"
	// GitLabWebhookDisabled runs GitLab without accepting hooks.
	GitLabWebhookDisabled = "disabled"
	gitLabLegacyMode      = "token"
)

// GitLab holds one GitLab API endpoint, worker account and hook authentication mode.
type GitLab struct {
	Endpoint      string `name:"endpoint" description:"HTTPS GitLab API v4 root, including any instance subpath (required for gitlab)"`
	Token         string `name:"token" secret:"true" description:"Dedicated GitLab worker token with Developer role and api scope (required for gitlab)"`
	WebhookMode   string `name:"webhook-mode" default:"signing" description:"GitLab webhook authentication: signing, token (legacy), or disabled"`
	WebhookSecret string `name:"webhook-secret" secret:"true" description:"GitLab signing token or legacy secret matching webhook-mode (required unless disabled)"`
	CAFile        string `name:"ca-file" description:"Optional PEM CA bundle for the server's GitLab API requests"`
}

func (g GitLab) validate() error {
	if strings.TrimSpace(g.Endpoint) == "" {
		return &configulator.RequiredError{Path: "gitlab.endpoint"}
	}
	u, err := url.Parse(g.Endpoint)
	if err != nil || u.Scheme != httpsScheme || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawPath != "" ||
		strings.ContainsAny(g.Endpoint, "?#%\\") || !cleanRoot(u.Path) || !strings.HasSuffix(strings.TrimSuffix(u.Path, "/"), "/api/v4") {
		return errors.New("gitlab.endpoint must be an HTTPS API v4 root without credentials, query or fragment")
	}
	if strings.TrimSpace(g.Token) == "" {
		return &configulator.RequiredError{Path: "gitlab.token"}
	}
	switch g.WebhookMode {
	case GitLabWebhookDisabled:
		if g.WebhookSecret != "" {
			return errors.New("gitlab.webhook-secret must be unset when gitlab.webhook-mode is disabled")
		}
	case "signing", gitLabLegacyMode:
		if strings.TrimSpace(g.WebhookSecret) == "" {
			return &configulator.RequiredError{Path: "gitlab.webhook-secret"}
		}
	default:
		return errors.New("gitlab.webhook-mode must be signing, token, or disabled")
	}
	return nil
}
