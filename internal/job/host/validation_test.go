//go:build linux || darwin

package host_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job/host"
)

func TestRejectRedirectedLock(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	must(t, err)
	defer root.Close()
	must(t, host.Write(root, "original", []byte("data")))
	must(t, root.Symlink("original", "alias"))
	if lock, err := host.TryLock(root, "alias"); err == nil {
		lock.Close()
		t.Fatal("locked symlink")
	}
}

func TestRejectRedirectedStore(t *testing.T) {
	t.Parallel()
	path := directory(t)
	store := open(t, path)
	moved := path + "-moved"
	must(t, os.Rename(path, moved))
	must(t, os.Symlink(moved, path))
	if store.Check(t.Context()) == nil {
		t.Fatal("followed redirected store")
	}
}

func TestCorruptInstallation(t *testing.T) {
	t.Parallel()
	path := directory(t)
	s := open(t, path)
	must(t, s.WithLock(t.Context(), func(root *os.Root) error {
		return host.Write(root, identity, []byte(`{"schema":1,"backend":"local","id":"invalid"}`))
	}))
	if _, err := host.Open(t.Context(), path, local); err == nil {
		t.Fatal("accepted malformed installation ID")
	}
}

func TestForeignLayout(t *testing.T) {
	t.Parallel()
	path := directory(t)
	s := open(t, path)
	must(t, os.Chmod(filepath.Join(path, "attempts"), 0750))
	if s.Check(t.Context()) == nil {
		t.Fatal("accepted insecure attempts directory")
	}
}

func TestRepeatCleanup(t *testing.T) {
	t.Parallel()
	s := open(t, directory(t))
	must(t, s.WithLock(t.Context(), func(root *os.Root) error {
		const dir = "attempts/one"
		const file = dir + "/data"
		must(t, host.Mkdir(root, dir))
		must(t, host.Write(root, file, nil))
		must(t, host.Remove(root, dir))
		return host.Remove(root, file)
	}))
}
