package cmd

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitea"
)

func giteaProvider(cfg *config.Config, manual bool) (*provider, error) {
	g := cfg.Gitea
	platform := gitea.Platform(g.Endpoint)
	names := gitea.Names()
	f := filter.NewWithNames(cfg.Repositories, cfg.Forks, names)
	p := &provider{platform: platform, names: names, filter: f, valid: f.Allows, binding: vcs.NewBinding(platform, "", false), timeout: 4 * time.Second}
	if manual {
		return p, nil
	}
	httpClient, err := forgeClient(g.CAFile)
	if err != nil {
		return nil, err
	}
	client := gitea.New(platform.Endpoint, g.Token, g.WebhookSecret, f, httpClient)
	p.principal = func(ctx context.Context) (int64, error) {
		id, err := client.Identify(ctx)
		if errors.Is(err, gitea.ErrAuth) {
			return 0, fmt.Errorf("%w: %w", errPermanentProvider, err)
		}
		return id, err
	}
	p.issuer, p.lister, p.decoder = client, client, client
	return p, nil
}

func forgeClient(path string) (*http.Client, error) {
	client := &http.Client{Timeout: apiTimeout}
	if path == "" {
		return client, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read forge CA bundle: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, err
	}
	for {
		data = bytes.TrimSpace(data)
		block, rest := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" || !bytes.HasPrefix(data, []byte("-----BEGIN CERTIFICATE-----")) {
			return nil, errors.New("invalid forge CA bundle")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse forge CA certificate: %w", err)
		}
		roots.AddCert(cert)
		if len(bytes.TrimSpace(rest)) == 0 {
			break
		}
		data = rest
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
