package cmd_test

import (
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
)

func TestForgeProvider(t *testing.T) {
	t.Parallel()
	for _, provider := range []string{config.ProviderGitea, config.ProviderForgejo} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/git/api/v1/user" || r.Header.Get("Authorization") != "token scoped" {
					t.Error("wrong identity request")
				}
				fmt.Fprint(w, `{"id":42}`)
			}))
			defer s.Close()
			f := config.Forge{Endpoint: s.URL + "/git", Token: "scoped", WebhookSecret: "signed"}
			cfg := &config.Config{Provider: provider, Repositories: []string{fixtureRepo}, Gitea: f, Forgejo: f}
			manual, err := cmd.Select(t.Context(), cfg, true)
			if err != nil {
				t.Fatal(err)
			}
			if !manual.Allowed(fixtureRepo) || manual.Allowed("example-org/not-allowed") || manual.Allowed("example-org/..") || manual.Principal != "" || manual.Name != provider || manual.Endpoint != s.URL+"/git/" || manual.Deadline <= 0 {
				t.Fatal("manual selection lost the allowlist or worker settings")
			}
			if _, err = cmd.Select(t.Context(), cfg, false); err == nil {
				t.Fatal("trusted an unknown CA")
			}
			f.CAFile = fileFixture(t, "invalid.pem", "not a certificate")
			cfg.Gitea, cfg.Forgejo = f, f
			if _, err = cmd.Select(t.Context(), cfg, false); err == nil {
				t.Fatal("accepted malformed CA")
			}
			f.CAFile = fileFixture(t, "test.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})))
			cfg.Gitea, cfg.Forgejo = f, f
			selected, err := cmd.Select(t.Context(), cfg, false)
			if err != nil {
				t.Fatal(err)
			}
			if selected.Principal != "42" || selected.Timeout <= 0 || selected.Timeout >= 5*time.Second || !selected.Ready {
				t.Fatal("incorrect provider binding, delivery budget or dependencies")
			}
		})
	}
}

func TestForgeAuthRetry(t *testing.T) {
	t.Parallel()
	for _, provider := range []string{config.ProviderGitea, config.ProviderForgejo} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden} {
				const secret = "fixture-not-for-logs"
				s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, secret, status) }))
				defer s.Close()
				f := config.Forge{Endpoint: s.URL, Token: secret, CAFile: fileFixture(t, "test.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})))}
				_, err := cmd.Select(t.Context(), &config.Config{Provider: provider, Gitea: f, Forgejo: f}, false)
				if err == nil || cmd.Permanent(err) || strings.Contains(err.Error(), secret) || strings.Count(err.Error(), provider+".token") != 1 || !strings.Contains(err.Error(), fmt.Sprint(status)) {
					t.Errorf("%d: expected retryable error naming the token setting and status without its value", status)
				}
			}
		})
	}
}
