package cmd_test

import (
	"context"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
)

const (
	gitLabRepo          = "example-org/team/library"
	gitLabWorkerToken   = "example-worker-token"
	gitLabWebhookSecret = "example-webhook-secret"
)

func TestGitLabManualSelectionIsNetworkFreeAndScoped(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		Provider: config.ProviderGitLab, Repositories: []string{"Example-Org/team/*"},
		GitLab: config.GitLab{Endpoint: "https://example.com/git/api/v4", CAFile: filepath.Join(t.TempDir(), "missing-ca.pem")},
	}
	p, err := cmd.SelectGitLabForTest(t.Context(), cfg, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.Platform.Name != gitlab.Name || p.Platform.Endpoint != "https://example.com/git/api/v4/" || p.Binding.Instance == "" || p.Binding.Principal != "" || p.Binding.AdoptLegacy || p.HasClient || p.HasRetries {
		t.Fatalf("manual provider did not use static, non-legacy GitLab settings: %+v", p)
	}
	if !p.Allows(gitLabRepo) || p.Allows("example-org/team/nested/library") || p.Allows("example-org/../library") || p.Allows("example-org/outside/library") {
		t.Fatal("manual path did not apply subgroup and glob restrictions")
	}
}

func TestGitLabWiringBindsWorkerAndHonorsWebhookMode(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, mode string
		ready      bool
		status     int
	}{
		{"ready", gitlab.WebhookToken, true, http.StatusAccepted},
		{"not bound", gitlab.WebhookToken, false, http.StatusServiceUnavailable},
		{"polling only", config.GitLabWebhookDisabled, true, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := gitLabConfig(t, http.StatusOK)
			cfg.GitLab.WebhookMode = tc.mode
			if tc.mode == config.GitLabWebhookDisabled {
				cfg.GitLab.WebhookSecret = ""
			}
			var queued []string
			p, err := cmd.SelectGitLabForTest(t.Context(), cfg, false, tc.ready, func(_ context.Context, name string) error {
				queued = append(queued, name)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !p.HasClient || p.HasRetries || p.Binding.Principal != "51" || p.Binding.AdoptLegacy || !p.Allows(gitLabRepo) {
				t.Fatal("server did not bind to the authenticated GitLab bot and allowlist")
			}
			body := `{"object_kind":"push","event_name":"push","checkout_sha":"0123456789abcdef","ref":"refs/heads/main","project":{"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main"}}`
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(body))
			req.Header.Set("X-Gitlab-Event", "Push Hook")
			req.Header.Set("X-Gitlab-Token", gitLabWebhookSecret)
			rec := httptest.NewRecorder()
			p.Hook.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("webhook status = %d; want %d", rec.Code, tc.status)
			}
			if tc.status == http.StatusAccepted && (len(queued) != 1 || queued[0] != gitLabRepo) || tc.status != http.StatusAccepted && len(queued) != 0 {
				t.Fatalf("queued = %v for status %d", queued, rec.Code)
			}
		})
	}
}

func TestGitLabWiringKeepsTokenOutOfBindingErrors(t *testing.T) {
	t.Parallel()
	cfg := gitLabConfig(t, http.StatusUnauthorized)
	_, err := cmd.SelectGitLabForTest(t.Context(), cfg, false, false, nil)
	if err == nil || !strings.Contains(err.Error(), "gitlab.token") || strings.Contains(err.Error(), gitLabWorkerToken) {
		t.Fatalf("bind error = %v; want a redacted gitlab.token diagnostic", err)
	}
}

func gitLabConfig(t *testing.T, status int) *config.Config {
	t.Helper()
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Private-Token") != gitLabWorkerToken {
			t.Error("unexpected GitLab API method or authentication")
		}
		switch r.URL.Path {
		case "/api/v4/user":
			w.WriteHeader(status)
			if status != http.StatusOK {
				_, _ = fmt.Fprint(w, gitLabWorkerToken)
				return
			}
			_, _ = fmt.Fprint(w, `{"id":51}`)
		case "/api/v4/projects/1", "/api/v4/projects/" + gitLabRepo:
			_, _ = fmt.Fprint(w, `{"id":1,"path_with_namespace":"example-org/team/library","default_branch":"main","archived":false,"permissions":{"project_access":{"access_level":30}}}`)
		default:
			t.Errorf("unexpected GitLab API path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(s.Close)
	ca := filepath.Join(t.TempDir(), "test-ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return &config.Config{
		Provider: config.ProviderGitLab, Repositories: []string{"example-org/team/*"}, Forks: true,
		GitLab: config.GitLab{Endpoint: s.URL + "/api/v4/", Token: gitLabWorkerToken, CAFile: ca, WebhookMode: gitlab.WebhookToken, WebhookSecret: gitLabWebhookSecret},
	}
}
