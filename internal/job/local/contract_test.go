//go:build linux || darwin

package local_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/job"
	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
	"github.com/USA-RedDragon/renod/internal/job/local"
	"github.com/USA-RedDragon/renod/internal/job/runnertest"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == local.Supervisor {
		if os.Getenv("GITHUB_PRIVATE_KEY") != "" || os.Getenv("GITHUB_WEBHOOK_SECRET") != "" || os.Getenv("SERVER_CANARY") != "" {
			os.Exit(2)
		}
		nodePath := filepath.Join(filepath.Dir(os.Args[2]), "bin")
		if err := local.SuperviseWithNodePathForTest(os.Args[2:], nodePath); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestContract(t *testing.T) {
	t.Parallel()
	runnertest.Run(t, newFixture)
	runnertest.Handoff(t, newFixture)
	runnertest.Retries(t, newFixture)
}

type fixture struct {
	t     *testing.T
	dir   string
	spec  runner.Spec
	mu    sync.Mutex
	gate  func()
	names map[string]string
}

const controlled = `set -eu
attempt=$(basename "$(dirname "$(dirname "$PWD")")")
test -n "$RENOVATE_TOKEN"
echo "$attempt" >> "$1/starts"
while ! test -f "$1/$attempt" && ! test -f "$1/done"; do sleep 0.02; done
echo "$attempt" >> "$1/exits"
if test -e "$1/$attempt.limited"; then
  if test "${RENOVATE_EXIT_CODE_FOR_ERRORS:-}" = true; then exit 4; fi
  exit 75
fi
test ! -e "$1/$attempt.failed"`

const fakeNode = `#!/bin/sh
set -eu
test "$1" = --input-type=commonjs && test "$2" = -e
shift 3
test "$1" = -- && test "$2" = --inherit-worker-group
shift 2
export RENOVATE_EXIT_CODE_FOR_ERRORS=true
status=0
"$@" || status=$?
if test "$status" = 4; then exit 75; fi
exit "$status"`

func newFixture(t *testing.T, opts runnertest.Options) runnertest.Fixture {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if opts.RetryOnRateLimit {
		bin := filepath.Join(base, "bin")
		if err := os.Mkdir(bin, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(bin, "node")
		if err := os.WriteFile(path, []byte(fakeNode), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	f := &fixture{t: t, dir: filepath.Join(base, "state"), names: make(map[string]string), spec: runner.Spec{RetryOnRateLimit: opts.RetryOnRateLimit, Command: []string{"/bin/sh", "-c", controlled, "worker", base}, Platform: vcs.Platform{Name: "example", Endpoint: "https://api.example.org", Deadline: opts.Deadline}, Retention: opts.TTL, Concurrency: opts.Concurrency}}
	t.Cleanup(func() {
		f.touch("done")
		f.until(func() bool {
			for name, attempt := range f.names {
				if _, err := os.Stat(f.event(attempt)); err == nil {
					continue
				}
				if !f.finished(name) {
					return false
				}
			}
			return true
		})
	})
	return f
}

func (f *fixture) event(file string) string { return filepath.Join(filepath.Dir(f.dir), file) }
func (f *fixture) touch(file string) {
	if err := os.WriteFile(f.event(file), nil, 0o600); err != nil {
		f.t.Error(err)
	}
}
func (f *fixture) until(ready func() bool) {
	f.t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.After(8 * time.Second)
	for !ready() {
		select {
		case <-ticker.C:
		case <-timeout:
			f.t.Fatal("timed out waiting for local worker")
		}
	}
}
func (f *fixture) store(ctx context.Context) *host.Store {
	store, err := host.Open(ctx, f.dir, "local")
	if err != nil {
		f.t.Fatal(err)
	}
	return store
}
func (f *fixture) Check(ctx context.Context) error { return f.store(ctx).Check(ctx) }
func (f *fixture) Restart()                        {}
func (f *fixture) Open(issuer runnertest.Issuer) job.Runner {
	return runner.New(f.store(f.t.Context()), f.spec, issuer, f.launch)
}
func (f *fixture) HoldStart(entered chan<- struct{}, resume <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gate = func() { close(entered); <-resume }
}
func (f *fixture) launch(ctx context.Context, ticket runner.Ticket, lock *os.File) error {
	f.mu.Lock()
	gate := f.gate
	f.gate = nil
	f.mu.Unlock()
	if gate != nil {
		gate()
	}
	if err := local.Launch(f.dir)(ctx, ticket, lock); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.names[ticket.Name] = ticket.Attempt
	f.until(func() bool { return strings.Contains(f.events("starts"), ticket.Attempt) })
	return nil
}
func (f *fixture) events(file string) string {
	data, err := os.ReadFile(f.event(file))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		f.t.Error(err)
	}
	return string(data)
}
func (f *fixture) finished(name string) bool {
	ctx := context.WithoutCancel(f.t.Context())
	r := runner.New(f.store(ctx), f.spec, nil, nil)
	_, ok, err := r.Finished(ctx, name)
	if err != nil {
		f.t.Error(err)
	}
	return ok
}
func (f *fixture) Finish(id string, result runnertest.Result) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for name, attempt := range f.names {
		if strings.HasSuffix(name, "."+id) {
			switch result {
			case runnertest.Failure:
				f.touch(attempt + ".failed")
			case runnertest.RateLimited:
				f.touch(attempt + ".limited")
			case runnertest.Success:
			}
			f.touch(attempt)
			f.until(func() bool { return f.finished(name) })
			return
		}
	}
	f.t.Fatal("unknown worker")
}
func (f *fixture) Observe() runnertest.Evidence {
	f.mu.Lock()
	defer f.mu.Unlock()
	byAttempt := map[string]string{}
	for name, attempt := range f.names {
		_, id, _ := strings.Cut(name, ".")
		byAttempt[attempt] = id
	}
	ids := func(file string) []string {
		attempts := strings.Fields(f.events(file))
		for i, attempt := range attempts {
			attempts[i] = byAttempt[attempt]
		}
		return attempts
	}
	evidence := runnertest.Evidence{Starts: ids("starts"), Exits: ids("exits")}
	files, err := filepath.Glob(filepath.Join(f.dir, "attempts", "*", "credential.json"))
	if err != nil {
		f.t.Fatal(err)
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			f.t.Fatal(err)
		}
		var ticket runner.Ticket
		if json.Unmarshal(data, &ticket) != nil || filepath.Base(filepath.Dir(file)) != ticket.Attempt {
			f.t.Fatal("invalid credential owner")
		}
		_, id, _ := strings.Cut(ticket.Name, ".")
		evidence.Owners = append(evidence.Owners, id)
	}
	return evidence
}
