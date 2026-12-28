package cmd_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/gitlab"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/client-go/kubernetes/scheme"
)

const sharedGitLabAPI = "/api/v4/"

type sharedGitLabFixture struct {
	*httptest.Server
	identityReads atomic.Int32
	projectReads  atomic.Int32
}

func newSharedGitLabFixture(t *testing.T, repos []string) *sharedGitLabFixture {
	t.Helper()
	f := &sharedGitLabFixture{}
	projects := make(map[string]string, len(repos))
	for i, repo := range repos {
		projects[sharedGitLabAPI+"projects/"+url.PathEscape(repo)] = fmt.Sprintf(
			`{"id":%d,"path_with_namespace":%q,"default_branch":"main","archived":false,"permissions":{"project_access":{"access_level":30}}}`, i+1, repo)
	}
	f.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Private-Token") != gitLabWorkerToken {
			t.Errorf("unexpected GitLab credential operation: %s %s", r.Method, r.URL.EscapedPath())
			http.Error(w, "unexpected credential operation", http.StatusForbidden)
			return
		}
		path := r.URL.EscapedPath()
		switch {
		case path == sharedGitLabAPI+"user":
			f.identityReads.Add(1)
			writeJobResponse(t, w, `{"id":42}`)
		case projects[path] != "":
			f.projectReads.Add(1)
			writeJobResponse(t, w, projects[path])
		default:
			t.Errorf("unexpected GitLab API path: %s", path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func TestSharedTokenTerm(t *testing.T) {
	t.Parallel()
	for _, provider := range []string{config.ProviderGitea, config.ProviderForgejo, config.ProviderGitLab} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			b, env, checkTerm := sharedTermProvider(t, provider)
			var elected atomic.Pointer[coordinationv1.Lease]
			cursor := make(chan struct{}, 1)
			kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/v1/namespaces/renovate/secrets/renovate-server-provider":
					writeBinding(t, w, b)
				case leasePath:
					if r.Method == http.MethodPut {
						data, err := io.ReadAll(r.Body)
						if err != nil {
							t.Error(err)
							return
						}
						lease := &coordinationv1.Lease{}
						if _, _, err = scheme.Codecs.UniversalDeserializer().Decode(data, nil, lease); err != nil {
							t.Error(err)
							return
						}
						elected.Store(lease)
					}
					if lease := elected.Load(); lease != nil {
						if err := json.NewEncoder(w).Encode(lease); err != nil {
							t.Error(err)
						}
						return
					}
					writeJobResponse(t, w, `{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"renovate-server","uid":"election"},"spec":{"holderIdentity":"","leaseTransitions":1}}`)
				case leasePath + "-start":
					select {
					case cursor <- struct{}{}:
					default:
					}
					writeJobResponse(t, w, `{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"renovate-server-start"}}`)
				case jobsPath:
					if r.URL.Query().Get("watch") == "true" {
						<-r.Context().Done()
						return
					}
					writeJobResponse(t, w, emptyJobs)
				default:
					t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer kube.Close()
			var lc net.ListenConfig
			listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			host, port, err := net.SplitHostPort(listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			if err = listener.Close(); err != nil {
				t.Fatal(err)
			}
			env["PROVIDER"], env["HTTP_PORT"], env["HTTP_BIND"] = provider, port, host
			root := command(t, kube.URL, env)
			ctx, cancel := context.WithCancel(root.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- root.ExecuteContext(ctx) }()
			select {
			case <-cursor:
				cancel()
			case <-ctx.Done():
				t.Error("shared-token term never reconciled")
			case err := <-done:
				t.Fatalf("command exited before first term: %v", err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			checkTerm()
		})
	}
}

func sharedTermProvider(t *testing.T, provider string) (vcs.Binding, map[string]string, func()) {
	t.Helper()
	if provider == config.ProviderGitLab {
		api := newSharedGitLabFixture(t, nil)
		endpoint, ca := api.URL+sharedGitLabAPI, forgeCA(t, api.Server)
		platform, err := gitlab.Platform(endpoint)
		if err != nil {
			t.Fatal(err)
		}
		cfg := &config.Config{
			Provider: provider,
			GitLab:   config.GitLab{Endpoint: endpoint, Token: gitLabWorkerToken, CAFile: ca, WebhookMode: config.GitLabWebhookDisabled},
		}
		p, err := cmd.SelectGitLabForTest(t.Context(), cfg, false, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		if !p.HasClient || p.HasRetries {
			t.Fatal("GitLab must have a provider client and no retry worker")
		}
		before := api.identityReads.Load()
		if before != 1 {
			t.Fatalf("provider selection made %d authenticated identity calls, want 1", before)
		}
		return vcs.NewBinding(platform, "42", false), map[string]string{
			"GITLAB_ENDPOINT": endpoint, "GITLAB_TOKEN": gitLabWorkerToken, "GITLAB_CA_FILE": ca,
			"GITLAB_WEBHOOK_MODE": config.GitLabWebhookDisabled,
		}, func() {
			if got := api.identityReads.Load() - before; got != 1 {
				t.Errorf("command made %d authenticated GitLab identity calls, want 1", got)
			}
		}
	}
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/user" || r.Method != http.MethodGet {
			t.Errorf("unexpected forge call %s %s", r.Method, r.URL.Path)
		}
		writeJobResponse(t, w, `{"id":42}`)
	}))
	t.Cleanup(api.Close)
	prefix := strings.ToUpper(provider) + "_"
	return vcs.NewBinding(vcs.Platform{Name: provider, Endpoint: api.URL + "/"}, "42", false), map[string]string{
		prefix + "ENDPOINT": api.URL, prefix + "TOKEN": "shared",
		prefix + "WEBHOOK_SECRET": "signed", prefix + "CA_FILE": forgeCA(t, api),
	}, func() {}
}
