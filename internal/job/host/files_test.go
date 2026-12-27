//go:build linux || darwin

package host_test

import (
	"os"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job/host"
)

const record = "repos/example.json"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestPublish(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	must(t, err)
	defer root.Close()
	const dir = "repos"
	must(t, host.Mkdir(root, dir))
	if host.Mkdir(root, dir) == nil {
		t.Fatal("reused directory")
	}
	must(t, host.Write(root, record, []byte("first")))
	old, err := root.Open(record)
	must(t, err)
	defer old.Close()
	before, err := old.Stat()
	must(t, err)
	if before.Mode().Perm() != 0600 {
		t.Fatal(before.Mode())
	}
	must(t, host.Write(root, record, []byte("first")))
	same, err := root.Stat(record)
	must(t, err)
	if !os.SameFile(before, same) {
		t.Fatal("rewrote identical record")
	}
	must(t, host.Write(root, record, []byte("second")))
	after, err := root.Stat(record)
	must(t, err)
	if os.SameFile(before, after) {
		t.Fatal("updated in place")
	}
	data, err := root.ReadFile(record)
	must(t, err)
	if string(data) != "second" {
		t.Fatal("wrong published value")
	}
	must(t, host.Remove(root, dir))
	must(t, host.Remove(root, dir))
	if _, err := root.Stat(dir); err == nil {
		t.Fatal("retained directory")
	}
}

func TestConfinement(t *testing.T) {
	t.Parallel()
	root, err := os.OpenRoot(t.TempDir())
	must(t, err)
	defer root.Close()
	must(t, host.Mkdir(root, "original"))
	must(t, root.Symlink("original", "alias"))
	for _, path := range []string{"alias", "alias/file", "../outside", "."} {
		if _, err := host.Read(root, path); err == nil || host.Write(root, path, nil) == nil || host.Remove(root, path) == nil {
			t.Fatalf("accepted %s", path)
		}
	}
}
