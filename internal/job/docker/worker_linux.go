package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/USA-RedDragon/renod/internal/job/worker"
)

// Worker waits for authorization and supervises one job as container PID 1.
func Worker() error {
	if os.Getpid() != 1 {
		return errors.New("container worker must run as PID 1")
	}
	status, err := os.ReadFile("/proc/self/status")
	if err != nil || os.Geteuid() != 12021 || os.Getegid() != 0 || !isolated(string(status)) {
		return errors.New("container process isolation requirements not met")
	}
	return runWorker(mountPath+"/grant", tempPath, 10*time.Second)
}

func isolated(status string) bool {
	for _, required := range []string{"CapEff:\t0000000000000000", "CapBnd:\t0000000000000000", "NoNewPrivs:\t1", "Seccomp:\t2"} {
		if !strings.Contains("\n"+status, "\n"+required+"\n") {
			return false
		}
	}
	return true
}

func runWorker(path, scratch string, grace time.Duration) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	g, err := waitGrant(ctx, path)
	if err != nil {
		return err
	}
	for _, dir := range []string{"home", "cache", "work"} {
		if err := os.Mkdir(filepath.Join(scratch, dir), 0700); err != nil {
			return err
		}
	}
	command := g.Command
	var exe string
	if g.RetryOnRateLimit {
		exe, err = exec.LookPath("node")
		if err != nil {
			return fmt.Errorf("rate-limit retry requires node in the worker image: %w", err)
		}
		command = worker.Wrap(exe, command)
	} else {
		exe, err = exec.LookPath(command[0])
	}
	if err != nil {
		return err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return err
	}
	defer reader.Close()
	attr := &os.ProcAttr{
		Dir:   scratch,
		Files: []*os.File{nil, writer, writer},
		Env:   g.environment(os.Environ()),
		Sys:   &syscall.SysProcAttr{Setpgid: true},
	}
	changed := make(chan os.Signal, 1)
	signal.Notify(changed, syscall.SIGCHLD)
	defer signal.Stop(changed)
	ctx, cancel := context.WithDeadline(ctx, g.Deadline)
	defer cancel()
	if err := ctx.Err(); err != nil {
		_ = writer.Close()
		return err
	}
	proc, err := os.StartProcess(exe, command, attr)
	closeErr := writer.Close()
	if err != nil {
		return err
	}

	logged := make(chan error, 1)
	go func() {
		err := copyWorkerLog(os.Stdout, reader, g.Token)
		if err != nil {
			cancel()
		}
		logged <- err
	}()
	result := superviseWorker(ctx, proc.Pid, changed, grace)
	groupErr := cleanWorkerGroup(proc.Pid)
	// A detached descendant may keep the log pipe open until the PID namespace exits.
	deadlineErr := reader.SetReadDeadline(time.Now().Add(time.Second))
	releaseErr, logErr := proc.Release(), <-logged
	var exit workerExitStatusError
	if g.RetryOnRateLimit && errors.As(result, &exit) && int(exit) == worker.RateLimitExitCode {
		if cleanupErr := errors.Join(ctx.Err(), groupErr, deadlineErr, closeErr, reader.Close(), releaseErr, logErr); cleanupErr != nil {
			return cleanupErr
		}
		return workerRateLimitedError{}
	}
	return errors.Join(result, releaseErr, logErr)
}

func cleanWorkerGroup(pid int) error {
	if err := syscall.Kill(-pid, syscall.SIGKILL); errors.Is(err, syscall.ESRCH) {
		return nil
	} else if err != nil {
		return err
	}
	for {
		if _, err := syscall.Wait4(-pid, nil, 0, nil); errors.Is(err, syscall.ECHILD) {
			return nil
		} else if err != nil && !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

type workerExitStatusError int

func (exit workerExitStatusError) Error() string { return fmt.Sprintf("worker exit status %d", exit) }

// PID 1 is the sole waiter: using Process.Wait concurrently could lose the main status.
func reapWorker(leader int) (bool, error) {
	for {
		var status syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &status, syscall.WNOHANG, nil)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return true, err
		}
		if pid == 0 {
			return false, nil
		}
		if pid == leader {
			if status.Signaled() {
				return true, fmt.Errorf("worker killed by %s", status.Signal())
			}
			if status.ExitStatus() != 0 {
				return true, workerExitStatusError(status.ExitStatus())
			}
			return true, nil
		}
	}
}

func superviseWorker(ctx context.Context, pid int, changed <-chan os.Signal, grace time.Duration) error {
	stop := ctx.Done()
	var kill <-chan time.Time
	for {
		select {
		case <-stop:
			_ = syscall.Kill(-pid, syscall.SIGTERM)
			stop = nil
			kill = time.After(grace)
		case <-kill:
			_ = syscall.Kill(-pid, syscall.SIGKILL)
			kill = nil
		case <-changed:
			if done, result := reapWorker(pid); done {
				if err := ctx.Err(); err != nil {
					return errors.Join(err, result)
				}
				return result
			}
		}
	}
}

func waitGrant(ctx context.Context, path string) (workerGrant, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		data, err := os.ReadFile(path)
		if err == nil {
			var g workerGrant
			if json.Unmarshal(data, &g) != nil || len(g.Command) == 0 || g.Command[0] == "" || g.Token == "" || !time.Now().Before(g.Deadline) {
				return workerGrant{}, errors.New("invalid or expired worker grant")
			}
			return g, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return workerGrant{}, err
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	return workerGrant{}, ctx.Err()
}

func (g workerGrant) environment(image []string) []string {
	const tokenKey = "RENOVATE_TOKEN"
	env := make([]string, 0, len(image)+len(g.Env)+1)
	for _, v := range image {
		key, _, _ := strings.Cut(v, "=")
		if _, overridden := g.Env[key]; !overridden && key != tokenKey {
			env = append(env, v)
		}
	}
	for key, v := range g.Env {
		if key != tokenKey {
			env = append(env, key+"="+v)
		}
	}
	return append(env, tokenKey+"="+g.Token)
}

func copyWorkerLog(dst io.Writer, src io.Reader, token string) error {
	secret := []byte(token)
	buf := make([]byte, 32*1024+len(secret))
	pending := 0
	for {
		n, err := src.Read(buf[pending:])
		data := buf[:pending+n]
		for {
			before, after, found := bytes.Cut(data, secret)
			if !found {
				break
			}
			if _, writeErr := dst.Write(before); writeErr != nil {
				return writeErr
			}
			if _, writeErr := io.WriteString(dst, "[REDACTED]"); writeErr != nil {
				return writeErr
			}
			data = after
		}
		// Only a suffix matching a token prefix could complete in the next read.
		keep := 0
		if err == nil {
			keep = min(len(data), len(secret)-1)
			for keep > 0 && !bytes.HasSuffix(data, secret[:keep]) {
				keep--
			}
		}
		if _, writeErr := dst.Write(data[:len(data)-keep]); writeErr != nil {
			return writeErr
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		pending = copy(buf, data[len(data)-keep:])
	}
}
