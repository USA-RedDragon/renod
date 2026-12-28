//go:build linux || darwin

package local

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/USA-RedDragon/renod/internal/vcs"
)

func TestWorkerRateLimitOutcome(t *testing.T) {
	t.Parallel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		command   string
		retry     bool
		missing   bool
		wantRetry bool
		wantError string
		budget    time.Duration
		escaped   bool
		blocked   bool
	}{
		{name: "opt-in rate limit", command: `test "$1" = "arg with spaces" && test "$RENOVATE_TOKEN" = synthetic && exit 75; exit 2`, retry: true, wantRetry: true},
		{name: "direct exit 75", command: "exit 75", missing: true, wantError: "exit status 75"},
		{name: "opt-in ordinary failure", command: "exit 1", retry: true, wantError: "exit status 1"},
		{name: "opt-in missing node", command: "exit 75", retry: true, missing: true, wantError: "resolve node"},
		{name: "opt-in killed", command: `kill -KILL $$`, retry: true, wantError: "signal: killed"},
		{name: "opt-in log error", command: `mkdir ../../stdout.log.1; head -c 1048577 /dev/zero; exit 75`, retry: true, wantError: "rename"},
		{name: "opt-in timeout", command: `trap 'exit 75' TERM; while :; do :; done`, retry: true, budget: 300 * time.Millisecond, wantError: "context deadline exceeded"},
		{name: "opt-in escaped output", retry: true, escaped: true, wantError: "i/o timeout"},
		{name: "opt-in scratch cleanup error", command: `touch blocked; chmod 500 .; exit 75`, retry: true, blocked: true, wantError: "remove worker scratch"},
	} {
		if tc.blocked && os.Geteuid() == 0 {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			if tc.blocked {
				t.Cleanup(func() {
					err := os.Chmod(filepath.Join(dir, "scratch", "work"), 0o700)
					if err != nil && !errors.Is(err, os.ErrNotExist) {
						t.Error(err)
					}
				})
			}
			bin := t.TempDir()
			if !tc.missing {
				const relay = `#!/bin/sh
test "$4" = -- && test "$5" = --inherit-worker-group || exit 2
shift 5
exec "$@"
`
				path := filepath.Join(bin, "node")
				if err := os.WriteFile(path, []byte(relay), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			command := []string{"/bin/sh", "-c", tc.command, "worker", "arg with spaces"}
			if tc.escaped {
				command = []string{exe, "-test.run=^TestHoldWorkerOutput$", "--", "hold-worker-output"}
			}
			w := process{
				Worker:           Worker{Command: command},
				retryOnRateLimit: tc.retry,
				nodePath:         bin,
			}
			budget := tc.budget
			if budget == 0 {
				budget = 5 * time.Second
			}
			outcome, err := w.execute(dir, "example/repo", vcs.Credential{Value: "synthetic"}, time.Now().Add(budget))
			if outcome != tc.wantRetry {
				t.Errorf("retry = %t, want %t (error: %v)", outcome, tc.wantRetry, err)
			}
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Errorf("error = %v, want %q", err, tc.wantError)
			}
			if tc.missing && tc.retry {
				stderr, err := os.ReadFile(filepath.Join(dir, "stderr.log"))
				if err != nil || !strings.Contains(string(stderr), tc.wantError) {
					t.Errorf("stderr = %q, read error = %v, want %q", stderr, err, tc.wantError)
				}
			}
		})
	}
}

func SuperviseWithNodePathForTest(args []string, nodePath string) error {
	return supervise(args, nodePath)
}

func TestHoldWorkerOutput(t *testing.T) {
	t.Parallel()
	if os.Args[len(os.Args)-1] != "hold-worker-output" {
		return
	}
	cmd := exec.CommandContext(t.Context(), "/bin/sleep", "2")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	os.Exit(75)
}

func TestWorkerCannotConfirmTermination(t *testing.T) {
	t.Parallel()
	expired := make(chan time.Time)
	close(expired)
	done := make(chan error)
	defer close(done)
	result := make(chan error, 1)
	go func() { result <- awaitGroup(done, expired, func(bool) error { return ErrUncertain }) }()
	select {
	case err := <-result:
		if !errors.Is(err, ErrUncertain) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("unexpected timeout result: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiting on a process that could not be killed")
	}
}

func TestWorkerExitDoesNotReapBeforeSignals(t *testing.T) {
	t.Parallel()
	cmd := exec.CommandContext(t.Context(), "/usr/bin/true")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- observeWorkerExit(cmd.Process.Pid) }()
	observed := awaitGroup(done, time.After(5*time.Second), func(expired bool) error {
		if expired {
			t.Error("worker exit not observed")
		}
		if err := syscall.Kill(cmd.Process.Pid, 0); errors.Is(err, syscall.ESRCH) {
			t.Error("leader already reaped")
		}
		return nil
	})
	if err := cmd.Wait(); err != nil {
		t.Fatalf("leader reaped before final group signal: %v", err)
	}
	if observed != nil {
		t.Fatal(observed)
	}
}
