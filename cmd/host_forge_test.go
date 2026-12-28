//go:build linux

package cmd_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/USA-RedDragon/renovate-server/cmd"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

func TestHostForgeBinding(t *testing.T) {
	t.Parallel()
	for _, backend := range []string{config.RunnerLocal, config.RunnerDocker} {
		for _, forge := range []string{config.ProviderGitea, config.ProviderForgejo} {
			t.Run(backend+"/"+forge, func(t *testing.T) {
				t.Parallel()
				var account atomic.Int32
				account.Store(42)
				s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method != http.MethodGet || r.URL.Path != "/git/api/v1/user" {
						t.Error("unexpected provider request")
					}
					fmt.Fprintf(w, `{"id":%d}`, account.Load())
				}))
				defer s.Close()
				root := t.TempDir()
				f := config.Forge{Endpoint: s.URL + "/git", Token: "example-shared", WebhookSecret: "example-secret", CAFile: forgeCA(t, s)}
				cfg := &config.Config{Provider: forge, Repositories: []string{fixtureRepo}, Gitea: f, Forgejo: f}
				cfg.Jobs.Runner = backend
				cfg.Jobs.StateDir = filepath.Join(root, "queue")
				cfg.Jobs.Docker.Socket = filepath.Join(root, "missing")
				ctx := t.Context()
				if _, err := cmd.ForgeQueue(ctx, cfg, true); !errors.Is(err, host.ErrForeign) {
					t.Fatalf("manual before bind: %v", err)
				}
				if _, err := cmd.ForgeQueue(ctx, cfg, false); err != nil {
					t.Fatal(err)
				}
				account.Store(43)
				if _, err := cmd.ForgeQueue(ctx, cfg, false); !errors.Is(err, host.ErrForeign) {
					t.Fatalf("changed account: %v", err)
				}
				q, err := cmd.ForgeQueue(ctx, cfg, true)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := q.Enqueue(ctx, "example-org/not-allowed", queue.TriggerManual); !errors.Is(err, job.ErrInvalidRepository) {
					t.Error("lost allowlist")
				}
				if _, err := q.Enqueue(ctx, fixtureRepo, queue.TriggerManual); err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(filepath.Join(cfg.Jobs.StateDir, "releases.json")); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("unexpected release store")
				}
				cfg.Gitea.Endpoint += "/other"
				cfg.Forgejo.Endpoint += "/other"
				if _, err := cmd.ForgeQueue(ctx, cfg, true); !errors.Is(err, host.ErrForeign) {
					t.Fatalf("changed endpoint: %v", err)
				}
			})
		}
	}
}
