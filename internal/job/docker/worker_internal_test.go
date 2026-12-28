//go:build linux

package docker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

func TestWorkerMissingGrant(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "grant")
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := waitGrant(t.Context(), path)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 30*time.Second {
			t.Fatalf("missing grant: %v after %v", err, time.Since(start))
		}
	})
}

func TestWorkerInvalidGrant(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "grant")
	for _, data := range []string{
		`{"Deadline":"private-marker"}`,
		`{"Token":"private-marker","Command":["true"],"Deadline":"2000-01-01T00:00:00Z"}`,
		`{"Token":"private-marker","Deadline":"2100-01-01T00:00:00Z"}`,
		`{"Command":["true"],"Deadline":"2100-01-01T00:00:00Z"}`,
	} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := waitGrant(t.Context(), path); err == nil || strings.Contains(err.Error(), "private-marker") {
			t.Error("invalid grant accepted or echoed")
		}
	}
}

func TestWorkerOverlay(t *testing.T) {
	t.Parallel()
	g := workerGrant{Token: "from-grant", Env: map[string]string{"RENOVATE_TOKEN": "wrong", "A": "overlay"}}
	env := g.environment([]string{"TOOL=a=b", "A=image", "RENOVATE_TOKEN=stale"})
	if len(env) != 3 || !slices.Contains(env, "RENOVATE_TOKEN=from-grant") || !slices.Contains(env, "A=overlay") || !slices.Contains(env, "TOOL=a=b") {
		t.Fatal("expected image variables with managed overrides")
	}
}

func TestWorkerRedactsFragments(t *testing.T) {
	t.Parallel()
	var out strings.Builder
	chunks := iotest.OneByteReader(strings.NewReader("before:aabcaabc:aaabc:aab"))
	if err := copyWorkerLog(&out, chunks, "aabc"); err != nil {
		t.Fatal(err)
	}
	if out.String() != "before:[REDACTED][REDACTED]:a[REDACTED]:aab" {
		t.Fatal("split token or damaged surrounding bytes")
	}
}

func TestWorkerHelper(t *testing.T) {
	t.Parallel()
	if os.Getenv("TEST_CONTAINER_SUBREAPER") == "1" {
		if err := unix.Prctl(unix.PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0); err != nil {
			t.Fatal(err)
		}
		runErr := runWorker("grant", ".", time.Second)
		if _, err := unix.Wait4(-1, nil, unix.WNOHANG, nil); !errors.Is(err, unix.ECHILD) {
			t.Fatal("remaining descendants")
		}
		if runErr != nil {
			if code := WorkerExitCode(runErr); code != 1 {
				os.Exit(code)
			}
			t.Fatal(runErr)
		}
	}
}

func workerFixture(t *testing.T, script string, duration time.Duration) (string, error) {
	t.Helper()
	grant := workerGrant{Token: "fixture-token", Command: []string{"sh", "-c", script}, Deadline: time.Now().Add(duration), Env: map[string]string{"MODE": "overlay"}}
	data, err := json.Marshal(grant)
	if err != nil {
		t.Fatal(err)
	}
	return runWorkerFixture(t, data, "/usr/bin:/bin")
}

func runWorkerFixture(t *testing.T, data []byte, searchPath string) (string, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "grant")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/proc/self/exe", "-test.run=^TestWorkerHelper$")
	cmd.Dir = filepath.Dir(path)
	cmd.Env = []string{"TEST_CONTAINER_SUBREAPER=1", "IMAGE=tool", "MODE=default", "PATH=" + searchPath, "TMPDIR=" + cmd.Dir}
	cmd.WaitDelay = time.Second
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatal("worker hung")
	}
	return string(output), err
}

func TestWorkerExecution(t *testing.T) {
	t.Parallel()
	output, err := workerFixture(t, `printf '%s:%s:%s:' "$IMAGE" "$MODE" "$RENOVATE_TOKEN"; printf '%s\n' "$RENOVATE_TOKEN" >&2`, time.Minute)
	if err != nil || !strings.Contains(output, "tool:overlay:[REDACTED]:[REDACTED]") || strings.Contains(output, "fixture-token") {
		t.Fatalf("incorrect child output or status: %v", err)
	}
}

func TestWorkerNonzeroExit(t *testing.T) {
	t.Parallel()
	output, err := workerFixture(t, "exit 17", time.Minute)
	if err == nil || !strings.Contains(output, "exit status 17") {
		t.Error("lost primary exit status")
	}
}

func TestWorkerRateLimitStatus(t *testing.T) {
	t.Parallel()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("requires node for the embedded wrapper")
	}
	const event = `{"msg":"Repository finished","repository":"org/repo","result":"rate-limit-exceeded","exitCode":4}`
	const script = `test "$1" = 'space and --flag' || exit 17; printf '%s\n' "$2" | tee "$RENOVATE_LOG_FILE"; exit 4`
	for _, tc := range []struct {
		name       string
		optIn      bool
		searchPath string
		script     string
		want       int
		diagnostic string
	}{
		{"confirmed", true, filepath.Dir(node) + ":/usr/bin:/bin", script, 75, event},
		{"missing node", true, t.TempDir(), script, 1, "requires node"},
		{"disabled without node", false, t.TempDir(), "exit 75", 1, "worker exit status 75"},
		{"direct 75", true, filepath.Dir(node) + ":/usr/bin:/bin", "exit 75", 1, "worker exit status"},
		{"stdout is not evidence", true, filepath.Dir(node) + ":/usr/bin:/bin", `printf '%s\n' "$2"; exit 4`, 1, "worker exit status 4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			data, err := json.Marshal(map[string]any{
				"Token": "fixture-token", "Command": []string{"/bin/sh", "-c", tc.script, "fixture", "space and --flag", event},
				"Deadline": time.Now().Add(time.Minute), "Env": map[string]string{"RENOVATE_REPOSITORIES": "org/repo"},
				"RetryOnRateLimit": tc.optIn,
			})
			if err != nil {
				t.Fatal(err)
			}
			output, err := runWorkerFixture(t, data, tc.searchPath)
			var status *exec.ExitError
			if !errors.As(err, &status) || status.ExitCode() != tc.want || !strings.Contains(output, tc.diagnostic) {
				t.Fatalf("want status %d and %q, got %v: %s", tc.want, tc.diagnostic, err, output)
			}
		})
	}
}

func TestWorkerReapsOrphansWhileRunning(t *testing.T) {
	t.Parallel()
	output, err := workerFixture(t, `orphan=$(sleep 0.05 >/dev/null 2>&1 & echo $!); sleep 0.3; test ! -d "/proc/$orphan" && echo reaped`, time.Minute)
	if err != nil || !strings.Contains(output, "reaped") {
		t.Error("orphan not reaped during execution")
	}
}

func TestWorkerDeadline(t *testing.T) {
	t.Parallel()
	output, err := workerFixture(t, `trap 'echo terminated; trap "" TERM; exec sleep 2' TERM; sleep 2`, 500*time.Millisecond)
	if err == nil || !strings.Contains(output, "terminated") || !strings.Contains(output, "deadline exceeded") || !strings.Contains(output, "killed") {
		t.Error("expected group TERM then KILL and deadline failure")
	}
}

func TestWorkerPrivateDirectories(t *testing.T) {
	t.Parallel()
	output, err := workerFixture(t, `for dir in home cache work; do test "$(stat -c '%a' "$dir")" = 700 || exit 1; done; echo prepared`, time.Minute)
	if err != nil || !strings.Contains(output, "prepared") {
		t.Fatal("missing private worker directories")
	}
}

func TestWorkerCleansBackgroundGroup(t *testing.T) {
	t.Parallel()
	_, err := workerFixture(t, `sleep 2 & exit 0`, time.Minute)
	if err != nil {
		t.Fatal("remaining child after successful exit")
	}
}

func TestWorkerRequiresPIDOne(t *testing.T) {
	t.Parallel()
	if err := Worker(); err == nil || !strings.Contains(err.Error(), "PID 1") {
		t.Error("worker must not assume ownership of other processes outside its namespace")
	}
}

func TestWorkerForwardsTermination(t *testing.T) {
	t.Parallel()
	output, err := workerFixture(t, `trap 'echo forwarded; exit 0' TERM; kill -TERM "$PPID"; for _ in $(seq 100); do sleep 0.02; done`, time.Minute)
	if err == nil || !strings.Contains(output, "forwarded") || !strings.Contains(output, "context canceled") {
		t.Error("expected forwarded TERM and canceled run")
	}
}

func TestWorkerAwaitsPublication(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "grant")
	synctest.Test(t, func(t *testing.T) {
		if err := os.WriteFile(path+".new", []byte(`{"Token":"delivered","Command":["renovate"],"Deadline":"2100-01-01T00:00:00Z"}`), 0600); err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(2*time.Second, func() {
			if err := os.Rename(path+".new", path); err != nil {
				t.Error(err)
			}
		})
		g, err := waitGrant(t.Context(), path)
		if err != nil || g.Token != "delivered" {
			t.Fatal("missed published grant")
		}
		if _, err = os.Stat(path); err != nil {
			t.Fatal("grant must remain until terminal observation")
		}
	})
}
func TestRuntimeGuards(t *testing.T) {
	t.Parallel()
	const safe = "CapEff:\t0000000000000000\nCapBnd:\t0000000000000000\nNoNewPrivs:\t1\nSeccomp:\t2\n"
	if !isolated(safe) {
		t.Fatal("rejected hardened process")
	}
	for _, line := range strings.FieldsFunc(safe, func(r rune) bool { return r == '\n' }) {
		if isolated(strings.ReplaceAll(safe, line, "")) {
			t.Fatalf("accepted missing runtime policy: %s", line)
		}
	}
}
