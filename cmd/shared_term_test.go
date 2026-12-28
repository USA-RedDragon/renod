package cmd_test

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/client-go/kubernetes/scheme"
)

func TestSharedTokenTerm(t *testing.T) {
	t.Parallel()
	for _, provider := range []string{config.ProviderGitea, config.ProviderForgejo} {
		t.Run(provider, func(t *testing.T) {
			t.Parallel()
			api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/user" || r.Method != http.MethodGet {
					t.Errorf("unexpected forge call %s %s", r.Method, r.URL.Path)
				}
				writeJobResponse(t, w, `{"id":42}`)
			}))
			defer api.Close()
			b := vcs.NewBinding(vcs.Platform{Name: provider, Endpoint: api.URL + "/"}, "42", false)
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
			prefix := strings.ToUpper(provider) + "_"
			root := command(t, kube.URL, map[string]string{
				"PROVIDER": provider, "HTTP_PORT": port, "HTTP_BIND": host,
				prefix + "ENDPOINT": api.URL, prefix + "TOKEN": "shared",
				prefix + "WEBHOOK_SECRET": "signed", prefix + "CA_FILE": forgeCA(t, api),
			})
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
		})
	}
}
