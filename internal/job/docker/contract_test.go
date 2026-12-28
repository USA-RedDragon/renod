//go:build linux

package docker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/config"
	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/docker"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
	"github.com/USA-RedDragon/renod/internal/job/runnertest"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

func TestContract(t *testing.T) {
	t.Parallel()
	factory := func(t *testing.T, opts runnertest.Options) runnertest.Fixture { return newFixture(t, opts) }
	runnertest.Run(t, factory)
	runnertest.Handoff(t, factory)
	runnertest.Retries(t, factory)
}

type fixture struct {
	t                                          *testing.T
	dir                                        string
	cfg                                        config.Docker
	spec                                       runner.Spec
	mu                                         sync.Mutex
	engine                                     string
	hold, onInspect                            func()
	created                                    []*docker.Container
	calls, exits                               []string
	offline, loseStart, failDelete, ignoreStop bool
}

func newFixture(t *testing.T, opts runnertest.Options) *fixture {
	t.Helper()
	sock, err := os.MkdirTemp("", "engine-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(sock); err != nil {
			t.Error(err)
		}
	})
	f := &fixture{t: t, dir: filepath.Join(t.TempDir(), "state"), engine: "engine-one",
		cfg:  config.Docker{Socket: filepath.Join(sock, "s"), Image: "sha256:" + strings.Repeat("a", 64), Network: "worker-egress", Memory: "256Mi", TmpSize: "64Mi", CPUMillis: 500, PidsLimit: 32},
		spec: runner.Spec{RetryOnRateLimit: opts.RetryOnRateLimit, Concurrency: opts.Concurrency, Retention: opts.TTL, Platform: vcs.Platform{Deadline: opts.Deadline, Name: "example", Endpoint: "https://api.example.org"}, Command: []string{"renovate"}},
	}
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", f.cfg.Socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: f, ReadHeaderTimeout: time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(l); !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	}()
	t.Cleanup(func() { _ = srv.Close(); <-done })
	return f
}

func (f *fixture) open(ctx context.Context, issuer runnertest.Issuer) *docker.Runner {
	f.t.Helper()
	store, err := host.Open(ctx, f.dir, config.RunnerDocker)
	if err != nil {
		f.t.Fatal(err)
	}
	r, err := docker.New(store, f.dir, f.spec, f.cfg, issuer)
	if err != nil {
		f.t.Fatal(err)
	}
	return r
}
func (f *fixture) Open(issuer runnertest.Issuer) job.Runner { return f.open(f.t.Context(), issuer) }
func (f *fixture) Check(ctx context.Context) error          { return f.open(ctx, nil).Check(ctx) }
func (f *fixture) Restart()                                 {}
func (f *fixture) HoldStart(entered chan<- struct{}, resume <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hold = func() { close(entered); <-resume }
}

const exitedStatus = "exited"

const (
	runLabel    = "renod.run"
	startAction = "start"
	killAction  = "kill"
)

func (f *fixture) Finish(id string, result runnertest.Result) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.created {
		if c != nil && c.Config.Labels[runLabel] == id && c.State.Running {
			c.State = docker.ContainerState{Status: exitedStatus, ExitCode: int(result), StartedAt: c.State.StartedAt, FinishedAt: time.Now()}
			f.exits = append(f.exits, id)
			return
		}
	}
	f.t.Fatal("no such active container")
}

func (f *fixture) Observe() runnertest.Evidence {
	f.mu.Lock()
	defer f.mu.Unlock()
	evidence := runnertest.Evidence{Exits: slices.Clone(f.exits)}
	for _, c := range f.created {
		if c == nil {
			continue
		}
		id := c.Config.Labels[runLabel]
		_, err := os.Stat(filepath.Join(c.Mounts[0].Source, "grant"))
		if err == nil || slices.Contains(f.exits, id) {
			evidence.Starts = append(evidence.Starts, id)
		}
	}
	files, err := filepath.Glob(filepath.Join(f.dir, "attempts", "*", "credential.json"))
	if err != nil {
		f.t.Fatal(err)
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		var ticket runner.Ticket
		if err != nil || json.Unmarshal(data, &ticket) != nil || ticket.Attempt != filepath.Base(filepath.Dir(file)) {
			f.t.Fatal("invalid credential owner")
		}
		_, id, _ := strings.Cut(ticket.Name, ".")
		evidence.Owners = append(evidence.Owners, id)
	}
	return evidence
}

func (f *fixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1.40")
	if path == "/events" {
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.offline {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	out := func(v any) {
		if err := json.NewEncoder(w).Encode(v); err != nil {
			f.t.Error(err)
		}
	}
	switch path {
	case "/version":
		out(map[string]string{"ApiVersion": "1.40"})
	case "/_ping":
		_, _ = w.Write([]byte("OK"))
	case "/info":
		out(map[string]string{"ID": f.engine})
	case "/images/" + f.cfg.Image + "/json":
		out(map[string]any{"Id": f.cfg.Image, "Os": "linux", "Architecture": runtime.GOARCH, "Config": docker.ContainerConfig{}})
	case "/networks/" + f.cfg.Network:
		out(map[string]string{"Name": f.cfg.Network, "Driver": "bridge", "Id": strings.Repeat("1", 64)})
	case "/containers/json":
		items := []map[string]any{}
		for _, c := range f.created {
			if c != nil {
				items = append(items, map[string]any{"Id": c.ID, "Labels": c.Config.Labels, "Names": []string{c.Name}})
			}
		}
		out(items)
	case "/containers/create":
		var req docker.CreateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			f.t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		c := &docker.Container{ID: fmt.Sprintf("%064x", len(f.created)+1), Name: "/" + r.URL.Query().Get("name"), Image: req.Image, Config: req.ContainerConfig, HostConfig: req.HostConfig, State: docker.ContainerState{Status: "created"}}
		for _, m := range req.HostConfig.Mounts {
			m.Destination = m.Target
			m.RW = !m.ReadOnly
			c.Mounts = append(c.Mounts, m)
		}
		f.created = append(f.created, c)
		w.WriteHeader(http.StatusCreated)
		out(map[string]string{"Id": c.ID})
	default:
		f.container(w, r, path)
	}
}

func (f *fixture) container(w http.ResponseWriter, r *http.Request, path string) {
	id, action, _ := strings.Cut(strings.TrimPrefix(path, "/containers/"), "/")
	for i, c := range f.created {
		if c == nil || c.ID != id {
			continue
		}
		if action == "json" {
			if hook := f.onInspect; hook != nil {
				f.onInspect = nil
				hook()
			}
			if err := json.NewEncoder(w).Encode(c); err != nil {
				f.t.Error(err)
			}
			return
		}
		f.calls = append(f.calls, action)
		switch action {
		case startAction:
			if c.State.Status != "created" {
				f.t.Error("restarted container")
			}
			c.State = docker.ContainerState{Status: "running", Running: true, StartedAt: time.Now()}
			if gate := f.hold; gate != nil {
				f.hold = nil
				f.mu.Unlock()
				gate()
				f.mu.Lock()
			}
			if f.loseStart {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		case "stop", killAction:
			if action == killAction || !f.ignoreStop {
				c.State = docker.ContainerState{Status: exitedStatus, ExitCode: 137, FinishedAt: time.Now()}
			}
		case "":
			if r.Method != http.MethodDelete || c.State.Running || f.failDelete {
				w.WriteHeader(http.StatusConflict)
				return
			}
			f.created[i] = nil
		default:
			f.t.Error("unexpected request", action)
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusNotFound)
}
