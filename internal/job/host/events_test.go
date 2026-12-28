//go:build linux || darwin

package host_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for signal")
	}
}

func TestWatchCrash(t *testing.T) {
	t.Parallel()
	const key = "HOST_TEST_STATE"
	if path := os.Getenv(key); path != "" {
		child := open(t, path)
		child.Lead(t.Context(), metrics.New(prometheus.NewRegistry()), func(ctx context.Context) {
			must(t, child.WithLock(ctx, func(root *os.Root) error {
				must(t, host.Write(root, record, []byte("child")))
				<-ctx.Done()
				return ctx.Err()
			}))
		})
		t.Fatal("unexpected child exit")
	}
	path := directory(t)
	s := open(t, path)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	changed := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Watch(ctx, func() {
			select {
			case changed <- struct{}{}:
			default:
			}
		})
	}()
	await(t, changed)
	exe, err := os.Executable()
	must(t, err)
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestWatchCrash$")
	cmd.Env = []string{key + "=" + path}
	cmd.Stderr = os.Stderr
	must(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	await(t, changed)
	must(t, cmd.Process.Kill())
	if err := cmd.Wait(); err == nil {
		t.Fatal("child did not crash")
	}
	must(t, s.WithLock(ctx, func(root *os.Root) error {
		data, err := root.ReadFile(record)
		must(t, err)
		if string(data) != "child" {
			t.Fatal("lost committed record")
		}
		return host.Remove(root, record)
	}))
	await(t, changed)
	regained := make(chan struct{})
	s.Lead(ctx, metrics.New(prometheus.NewRegistry()), func(context.Context) { close(regained); cancel() })
	await(t, regained)
	await(t, done)
}

func TestLeaderDrain(t *testing.T) {
	t.Parallel()
	path := directory(t)
	first := open(t, path)
	next := open(t, path)
	m := metrics.New(prometheus.NewRegistry())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	active := make(chan struct{})
	drain := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		first.Lead(ctx, m, func(ctx context.Context) {
			m.Queued.Set(1)
			m.Running.Set(1)
			m.Repositories.Set(2)
			m.CredentialReleasesPending.Set(3)
			m.TransientCredentialReleasesPending.Set(4)
			close(active)
			<-ctx.Done()
			select {
			case <-drain:
			case <-t.Context().Done():
			}
		})
	}()
	await(t, active)
	cancel()
	if testutil.ToFloat64(m.Leader) != 1 {
		t.Fatal("leader lost before drain")
	}
	must(t, next.WithLock(t.Context(), func(root *os.Root) error {
		if _, err := host.TryLock(root, "leader.lock"); !errors.Is(err, host.ErrBusy) {
			t.Fatalf("released before drain: %v", err)
		}
		return nil
	}))
	follower, cancelFollower := context.WithCancel(t.Context())
	defer cancelFollower()
	took := make(chan struct{})
	go func() {
		defer close(took)
		next.Lead(follower, metrics.New(prometheus.NewRegistry()), func(context.Context) { cancelFollower() })
	}()
	close(drain)
	await(t, done)
	await(t, took)
	if follower.Err() == nil {
		t.Fatal("no second term")
	}
	for _, g := range []prometheus.Gauge{m.Leader, m.Queued, m.Running, m.Repositories, m.CredentialReleasesPending, m.TransientCredentialReleasesPending} {
		if testutil.ToFloat64(g) != 0 {
			t.Fatal("stale gauge")
		}
	}
}
