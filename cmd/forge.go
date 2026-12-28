package cmd

import (
	"crypto/tls"
	"errors"
	"net/http"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/forgeapi"
)

func forgeProvider(cfg *config.Config, manual bool, g config.Forge, protocol forgeapi.Protocol, m forgeapi.Observer) (*provider, error) {
	platform := protocol.Platform(g.Endpoint)
	names := protocol.Names()
	f := filter.NewWithNames(cfg.Repositories, cfg.Forks, names)
	p := &provider{platform: platform, names: names, filter: f, valid: f.Allows, binding: vcs.NewBinding(platform, "", false), timeout: 4 * time.Second}
	if manual {
		return p, nil
	}
	httpClient, err := forgeClient(g.CAFile)
	if err != nil {
		return nil, err
	}
	client := protocol.NewWithMetrics(platform.Endpoint, g.Token, g.WebhookSecret, f, httpClient, m)
	p.principal = client.Identify
	p.issuer, p.lister, p.decoder = client, client, client
	return p, nil
}

func forgeClient(path string) (*http.Client, error) {
	client := &http.Client{Timeout: apiTimeout}
	if path == "" {
		return client, nil
	}
	roots, err := vcs.LoadCABundle(path, false)
	if err != nil {
		return nil, err
	}
	defaultTransport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("unexpected default HTTP transport")
	}
	transport := defaultTransport.Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	client.Transport = transport
	return client, nil
}
