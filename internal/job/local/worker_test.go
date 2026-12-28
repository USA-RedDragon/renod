//go:build linux || darwin

package local_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/local"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	workerResist     = "resist"
	workerTrue       = "/usr/bin/true"
	workerRepository = "example-org/Project"
	workerLiteral    = "$(echo surprise); $HOME *"
	workerMarker     = "synthetic-marker"
)

func probeWorker(t *testing.T, mode string) local.Worker {
	t.Helper()
	path, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return local.Worker{
		Command:  []string{path, "-test.run=^TestWorkerProbe$", "--", mode, workerLiteral},
		Platform: vcs.Platform{Name: "test", Endpoint: "https://example.invalid/"},
	}
}

func executeWorker(t *testing.T, w local.Worker, dir string, budget time.Duration) error {
	t.Helper()
	err := w.Execute(dir, workerRepository, vcs.Credential{Value: workerMarker}, time.Now().Add(budget))
	if _, statErr := os.Stat(filepath.Join(dir, "scratch")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("scratch survived: %v", statErr)
	}
	return err
}

func TestWorkerIsolation(t *testing.T) {
	t.Setenv("SSH_AUTH_SOCK", "not-for-worker")
	t.Setenv("DOCKER_HOST", "not-for-worker")
	t.Setenv("PATH", t.TempDir())
	dir := t.TempDir()
	w := probeWorker(t, "environment")
	w.Env = map[string]string{"LOG_LEVEL": workerLiteral,
		"RENOVATE_DRY_RUN": "full"}
	w.Config = filepath.Join(dir, "worker-config.json")
	if err := os.WriteFile(w.Config, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := executeWorker(t, w, dir, 10*time.Second); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerProbe(t *testing.T) {
	t.Parallel()
	if len(os.Args) < 5 || os.Args[2] != "--" {
		return
	}
	expectedGroup := os.Getpid()
	if os.Args[3] == "child" {
		expectedGroup = os.Getppid()
	}
	if syscall.Getpgrp() != expectedGroup {
		t.Fatal("no private process group")
	}
	if len(os.Args) != 5 || os.Args[4] != workerLiteral || slices.Contains(os.Args, workerMarker) {
		t.Fatal("unexpected argv")
	}
	switch os.Args[3] {
	case "leave-child":
		startWorkerChild(t)
	case workerResist:
		workerSignals(t, true)
	case "child":
		workerSignals(t, false)
	case "flood":
		for _, stream := range []*os.File{os.Stdout, os.Stderr} {
			chunk := strings.Repeat("x", 64<<10)
			for range 50 {
				if _, err := io.WriteString(stream, chunk); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := io.WriteString(stream, stream.Name()+"-end"); err != nil {
				t.Fatal(err)
			}
		}
	case "environment":
		checkWorkerEnvironment(t)
	default:
		t.Fatal("unknown probe")
	}
}

func checkWorkerEnvironment(t *testing.T) {
	t.Helper()
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	scratch := filepath.Dir(cwd)
	if filepath.Base(scratch) != "scratch" || filepath.Base(cwd) != "work" {
		t.Fatal("unexpected cwd")
	}
	if _, err = os.Stdin.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatal("open stdin")
	}
	expected := map[string]string{
		"PATH":                   "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
		"LOG_FORMAT":             "json",
		"LOG_LEVEL":              workerLiteral,
		"RENOVATE_PLATFORM":      "test",
		"RENOVATE_ENDPOINT":      "https://example.invalid/",
		"RENOVATE_REPOSITORIES":  workerRepository,
		"RENOVATE_TOKEN":         workerMarker,
		"RENOVATE_DRY_RUN":       "full",
		"RENOVATE_BINARY_SOURCE": "global",
		"RENOVATE_CONFIG_FILE":   filepath.Join(filepath.Dir(scratch), "worker-config.json"),
	}
	for key, base := range map[string]string{"HOME": "home",
		"TMPDIR":             "tmp",
		"XDG_CACHE_HOME":     "cache",
		"RENOVATE_BASE_DIR":  "work",
		"RENOVATE_CACHE_DIR": "cache"} {
		path := filepath.Join(scratch, base)
		expected[key] = path
		stat, err := os.Stat(path)
		if err != nil || !stat.IsDir() || stat.Mode().Perm() != 0o700 {
			t.Fatalf("bad private directory for %s", key)
		}
	}
	for _, item := range os.Environ() {
		key, value, _ := strings.Cut(item, "=")
		if want, ok := expected[key]; !ok || value != want {
			t.Fatalf("unexpected environment key or value for %s", key)
		}
		delete(expected, key)
	}
	if len(expected) != 0 {
		t.Fatal("missing worker variables")
	}
}

func TestWorkerRejectsUntrustedSettings(t *testing.T) {
	t.Parallel()
	for name, w := range map[string]local.Worker{
		"ambient lookup":     {Command: []string{"true"}},
		"relative config":    {Command: []string{workerTrue}, Config: "relative"},
		"managed token":      {Command: []string{workerTrue}, Env: map[string]string{"RENOVATE_TOKEN": "other"}},
		"extra environment":  {Command: []string{workerTrue}, Env: map[string]string{"SSH_AUTH_SOCK": "other"}},
		"missing executable": {Command: []string{filepath.Join(t.TempDir(), "missing")}},
		"nonzero":            {Command: []string{"/usr/bin/false"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := executeWorker(t, w, t.TempDir(), 10*time.Second)
			if err == nil || errors.Is(err, local.ErrUncertain) {
				t.Fatalf("wanted definite failure, got %v", err)
			}
		})
	}
}

func TestWorkerLogRotation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := executeWorker(t, probeWorker(t, "flood"), dir, 15*time.Second); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 5 {
		t.Fatalf("expected four log files and process evidence, got %d (%v)", len(entries), err)
	}
	for _, stream := range []string{"stdout", "stderr"} {
		path := filepath.Join(dir, stream+".log")
		for _, suffix := range []string{"", ".1"} {
			stat, err := os.Stat(path + suffix)
			if err != nil || stat.Size() > 1<<20 || stat.Size() == 0 || stat.Mode().Perm() != 0o600 {
				t.Fatalf("invalid log: %s%s (%v)", stream, suffix, err)
			}
		}
		data, err := os.ReadFile(path)
		if err != nil || !strings.Contains(string(data), stream+"-end") {
			t.Fatalf("missing end of %s: %v", stream, err)
		}
	}
}

func workerSignals(t *testing.T, resist bool) {
	t.Helper()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	if _, err := os.Stdout.WriteString("ready"); err != nil {
		t.Fatal(err)
	}
	timer := time.NewTimer(16 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-signals:
			if err := os.WriteFile("../../term", []byte(strconv.Itoa(syscall.Getpgrp())), 0o600); err != nil {
				t.Fatal(err)
			}
			if !resist {
				return
			}
		case <-timer.C:
			t.Fatal("signal watchdog elapsed")
		}
	}
}

func startWorkerChild(t *testing.T) {
	t.Helper()
	argv := probeWorker(t, "child").Command
	child := &exec.Cmd{Path: argv[0], Args: argv}
	child.Stderr = os.Stderr
	child.Env = []string{"GORACE=atexit_sleep_ms=0"}
	ready, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(ready, make([]byte, len("ready"))); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("../../ready", []byte(time.Now().Format(time.RFC3339Nano)), 0o600); err != nil {
		t.Fatal(err)
	}
	os.Exit(0)
}

func TestWorkerExpired(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := executeWorker(t, probeWorker(t, "flood"), dir, -time.Second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "stdout.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("prepared expired command")
	}
}

func TestWorkerGroup(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{workerResist, "leave-child"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			started := time.Now()
			budget := 10 * time.Second
			if mode == workerResist {
				budget = 2 * time.Second
			}
			err := executeWorker(t, probeWorker(t, mode), dir, budget)
			if mode == workerResist {
				if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, local.ErrUncertain) || time.Since(started) < 12*time.Second || time.Since(started) > 16*time.Second {
					t.Fatalf("deadline escalation %v: %v", time.Since(started), err)
				}
			} else {
				finished := time.Now()
				if err != nil {
					t.Fatal(err)
				}
				data, err := os.ReadFile(filepath.Join(dir, "ready"))
				if err != nil {
					t.Fatal(err)
				}
				ready, err := time.Parse(time.RFC3339Nano, string(data))
				if err != nil || ready.Before(started) || ready.After(finished) || finished.Sub(ready) > 2*time.Second {
					t.Fatalf("normal exit with descendant %v: %v", finished.Sub(ready), err)
				}
			}
			data, err := os.ReadFile(filepath.Join(dir, "term"))
			if err != nil {
				t.Fatal(err)
			}
			group, err := strconv.Atoi(string(data))
			if err != nil || group <= 1 {
				t.Fatal("invalid group")
			}
			checkWorkerEvidence(t, dir, group)
			if err := syscall.Kill(-group, 0); !errors.Is(err, syscall.ESRCH) {
				t.Fatalf("worker group remains: %v", err)
			}
		})
	}
}
func checkWorkerEvidence(t *testing.T, dir string, group int) {
	t.Helper()
	path := filepath.Join(dir, "worker.json")
	stat, err := os.Stat(path)
	if err != nil || stat.Mode().Perm() != 0o600 {
		t.Fatalf("worker evidence: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var ids struct {
		PID, PGID int
		StartedAt time.Time
	}
	if err := json.Unmarshal(data, &ids); err != nil || ids.StartedAt.IsZero() || ids.PID != group || ids.PGID != group {
		t.Fatalf("unexpected evidence: %v", err)
	}
}

func TestWorkerEvidenceCollision(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "worker.json")
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := executeWorker(t, probeWorker(t, "flood"), dir, 10*time.Second); !errors.Is(err, os.ErrExist) {
		t.Fatalf("worker evidence collision: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "existing" {
		t.Fatal("evidence overwritten")
	}
}
