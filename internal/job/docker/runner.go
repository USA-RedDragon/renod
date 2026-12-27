// Package docker runs gated workers through a local Docker-compatible Engine.
package docker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"runtime"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

type Runner struct {
	*runner.Runner
	store  *host.Store
	dir    string
	engine *Engine
}

type settings struct {
	Image, Network         string
	Memory, Tmp, CPU, Pids int64
	Config                 []byte
}

func New(store *host.Store, dir string, spec runner.Spec, cfg config.Docker, cleanup vcs.CredentialCleanup) (*Runner, error) {
	if runtime.GOOS != "linux" {
		return nil, errors.New("container jobs require Linux")
	}
	engine, err := NewEngine(cfg.Socket)
	if err != nil {
		return nil, err
	}
	policy := settings{Image: cfg.Image, Network: cfg.Network, Memory: cfg.MemoryBytes(), Tmp: cfg.TmpBytes(), CPU: cfg.CPUMillis, Pids: cfg.PidsLimit}
	if spec.Config != "" {
		policy.Config, err = os.ReadFile(spec.Config)
		if err != nil {
			return nil, err
		}
		spec.Config = ""
	}
	spec.External, err = json.Marshal(policy)
	if err != nil {
		return nil, err
	}
	q := &Runner{store: store, dir: dir, engine: engine}
	q.Runner = runner.New(store, spec, cleanup, q.launch)
	return q, nil
}

func (q *Runner) Check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := q.store.Check(ctx); err != nil {
		return err
	}
	return q.checkEngine(ctx)
}

func (q *Runner) checkEngine(ctx context.Context) error {
	id, err := q.engine.Check(ctx)
	if err != nil {
		return err
	}
	return q.store.WithLock(ctx, func(root *os.Root) error {
		const file = "engine-id"
		bound, err := host.Read(root, file)
		if errors.Is(err, os.ErrNotExist) {
			return host.Write(root, file, []byte(id))
		}
		if err != nil {
			return err
		}
		if string(bound) != id {
			return errors.New("jobs.state-dir belongs to another engine")
		}
		return nil
	})
}

func (q *Runner) launch(context.Context, runner.Ticket, *os.File) error { return errors.ErrUnsupported }
