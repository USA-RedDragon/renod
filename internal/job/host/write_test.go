//go:build linux || darwin

package host_test

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/job/host"
	"golang.org/x/sys/unix"
)

func TestShortWrite(t *testing.T) {
	t.Parallel()
	const key = "HOST_SHORT_WRITE"
	if dir := os.Getenv(key); dir != "" {
		s := open(t, dir)
		signal.Ignore(syscall.SIGXFSZ)
		var limit unix.Rlimit
		must(t, unix.Getrlimit(unix.RLIMIT_FSIZE, &limit))
		must(t, unix.Setrlimit(unix.RLIMIT_FSIZE, &unix.Rlimit{Cur: 2, Max: limit.Max}))
		// A coverage build writes its data files after the test returns.
		defer func() { must(t, unix.Setrlimit(unix.RLIMIT_FSIZE, &limit)) }()
		if err := s.Check(t.Context()); !errors.Is(err, unix.EFBIG) {
			t.Fatalf("ready on full store: %v", err)
		}
		err := s.WithLock(t.Context(), func(root *os.Root) error { return host.Write(root, record, []byte("partial")) })
		if !errors.Is(err, unix.EFBIG) {
			t.Fatalf("short write: %v", err)
		}
		return
	}
	dir := directory(t)
	s := open(t, dir)
	must(t, s.WithLock(t.Context(), func(root *os.Root) error { return host.Write(root, record, []byte("prior")) }))
	exe, err := os.Executable()
	must(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestShortWrite$")
	cmd.Env = []string{key + "=" + dir}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	must(t, cmd.Run())
	must(t, s.WithLock(t.Context(), func(root *os.Root) error {
		data, err := host.Read(root, record)
		must(t, err)
		if string(data) != "prior" {
			t.Fatal("partial data visible")
		}
		files, err := root.Open("repos")
		must(t, err)
		defer files.Close()
		names, err := files.Readdirnames(-1)
		must(t, err)
		if len(names) != 1 {
			t.Fatal("staging file leaked")
		}
		return nil
	}))
}
