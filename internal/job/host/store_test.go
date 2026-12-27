//go:build linux || darwin

package host_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"golang.org/x/sys/unix"
)

const (
	local    = "local"
	identity = "identity.json"
)

func directory(t *testing.T) string {
	t.Helper()
	parent, err := filepath.EvalSymlinks(t.TempDir())
	must(t, err)
	return filepath.Join(parent, "state")
}

func open(t *testing.T, path string) *host.Store {
	t.Helper()
	s, err := host.Open(t.Context(), path, local)
	must(t, err)
	return s
}

func TestIdentity(t *testing.T) {
	t.Parallel()
	path := directory(t)
	s := open(t, path)
	must(t, open(t, path).Check(t.Context()))
	if s.ID() == "" || s.ID() != open(t, path).ID() || s.ID() == open(t, directory(t)).ID() {
		t.Fatal("unstable or reused installation identity")
	}
	if _, err := host.Open(t.Context(), path, "docker"); err == nil {
		t.Fatal("changed backend")
	}
	must(t, s.WithLock(t.Context(), func(root *os.Root) error {
		for _, name := range []string{".", "repos", "attempts"} {
			info, err := root.Lstat(name)
			must(t, err)
			if info.Mode() != os.ModeDir|0700 {
				t.Fatal(name, info.Mode())
			}
		}
		return host.Write(root, identity, []byte("{}"))
	}))
	if s.Check(t.Context()) == nil {
		t.Fatal("accepted corrupt identity")
	}
	if _, err := host.Open(t.Context(), path, local); err == nil {
		t.Fatal("reinitialized corrupt store")
	}
	must(t, os.Remove(filepath.Join(path, identity)))
	if _, err := host.Open(t.Context(), path, local); err == nil {
		t.Fatal("reinitialized store missing identity")
	}
}

func TestRejectUnsafe(t *testing.T) {
	t.Parallel()
	path := directory(t)
	must(t, os.Mkdir(path, 0700))
	alias := path + "-alias"
	must(t, os.Symlink(path, alias))
	for _, dir := range []string{"relative", alias, filepath.Join(alias, "state")} {
		if _, err := host.Open(t.Context(), dir, local); err == nil {
			t.Fatalf("accepted %s", dir)
		}
	}
	must(t, os.Chmod(path, 0750))
	if _, err := host.Open(t.Context(), path, local); err == nil {
		t.Fatal("accepted group-readable directory")
	}
}

func TestLocks(t *testing.T) {
	t.Parallel()
	path := directory(t)
	s := open(t, path)
	other := open(t, path)
	var closed *os.Root
	must(t, s.WithLock(t.Context(), func(root *os.Root) error {
		closed = root
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		if err := other.Check(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lock wait: %v", err)
		}
		const name = "attempts/test.lock"
		f, err := host.TryLock(root, name)
		must(t, err)
		defer f.Close()
		flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFD, 0)
		must(t, err)
		if flags&unix.FD_CLOEXEC == 0 {
			t.Fatal("inheritable lock")
		}
		if _, err := host.TryLock(root, name); !errors.Is(err, host.ErrBusy) {
			t.Fatalf("contention: %v", err)
		}
		return nil
	}))
	if _, err := closed.Stat("."); err == nil {
		t.Fatal("leaked root")
	}
	must(t, other.Check(t.Context()))
	must(t, os.Rename(filepath.Join(path, "state.lock"), filepath.Join(path, "old.lock")))
	if s.Check(t.Context()) == nil {
		t.Fatal("accepted missing state lock")
	}
}
