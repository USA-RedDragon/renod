//go:build linux || darwin

package local

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const workerPath = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"

var errInvalidWorker = errors.New("invalid worker settings")

type process struct {
	Worker
	started, finished time.Time
}

// Execute runs one worker in a fresh private tree under the claimed attempt.
func (w Worker) Execute(dir, repository string, credential vcs.Credential, deadline time.Time) error {
	return (&process{Worker: w}).execute(dir, repository, credential, deadline)
}

func (w *process) execute(dir, repository string, credential vcs.Credential, deadline time.Time) error {
	if !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	if !filepath.IsAbs(dir) || (w.Config != "" && !filepath.IsAbs(w.Config)) {
		return errInvalidWorker
	}
	scratch := filepath.Join(dir, "scratch")
	if err := os.Mkdir(scratch, 0o700); err != nil {
		return fmt.Errorf("create worker scratch: %w", err)
	}
	return errors.Join(w.run(scratch, repository, credential, deadline), os.RemoveAll(scratch))
}

func (w *process) run(scratch, repository string, credential vcs.Credential, deadline time.Time) error {
	for _, name := range []string{"home", "tmp", "cache", "work"} {
		if err := os.Mkdir(filepath.Join(scratch, name), 0o700); err != nil {
			return fmt.Errorf("create worker directory: %w", err)
		}
	}
	env, err := w.environment(scratch, repository, credential)
	if err != nil {
		return err
	}
	argv, err := w.argv()
	if err != nil {
		return err
	}
	cmd := &exec.Cmd{
		Path: argv[0], Args: argv, Env: env,
		Dir:         filepath.Join(scratch, "work"),
		SysProcAttr: &syscall.SysProcAttr{Setpgid: true},
	}
	root, err := os.OpenRoot(filepath.Dir(scratch))
	if err != nil {
		return fmt.Errorf("open attempt: %w", err)
	}
	stdout, err := openWorkerLog(root, "stdout.log")
	if err != nil {
		return errors.Join(fmt.Errorf("open stdout: %w", err), root.Close())
	}
	stderr, err := openWorkerLog(root, "stderr.log")
	if err != nil {
		return errors.Join(fmt.Errorf("open stderr: %w", err), stdout.Close(), root.Close())
	}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	closeLogs := func() error { return errors.Join(stdout.Close(), stderr.Close(), root.Close()) }
	if err := w.runGroup(cmd, deadline, root, closeLogs); err != nil {
		return fmt.Errorf("run worker: %w", err)
	}
	return nil
}

func (w Worker) environment(scratch, repository string, credential vcs.Credential) ([]string, error) {
	values := map[string]string{
		"PATH":                   workerPath,
		"HOME":                   filepath.Join(scratch, "home"),
		"TMPDIR":                 filepath.Join(scratch, "tmp"),
		"XDG_CACHE_HOME":         filepath.Join(scratch, "cache"),
		"RENOVATE_CACHE_DIR":     filepath.Join(scratch, "cache"),
		"RENOVATE_BASE_DIR":      filepath.Join(scratch, "work"),
		"RENOVATE_BINARY_SOURCE": "global",
		"LOG_FORMAT":             "json",
		"RENOVATE_PLATFORM":      w.Platform.Name,
		"RENOVATE_ENDPOINT":      w.Platform.Endpoint,
		"RENOVATE_REPOSITORIES":  repository,
		"RENOVATE_TOKEN":         credential.Value,
	}
	if w.Config != "" {
		values["RENOVATE_CONFIG_FILE"] = w.Config
	}
	for k, v := range w.Env {
		switch k {
		case "LOG_LEVEL", "LOG_FORMAT", "RENOVATE_DRY_RUN",
			"RENOVATE_BINARY_SOURCE":
			values[k] = v
		default:
			return nil, errInvalidWorker
		}
	}
	env := make([]string, 0, len(values))
	for k, v := range values {
		env = append(env, k+"="+v)
	}
	return env, nil
}

func (w Worker) argv() ([]string, error) {
	const executable = "renovate"
	if len(w.Command) == 0 {
		w.Command = []string{executable}
	}
	name := w.Command[0]
	if filepath.IsAbs(name) {
		return w.Command, nil
	}
	if name != executable {
		return nil, errInvalidWorker
	}
	for _, dir := range filepath.SplitList(workerPath) {
		if path, err := exec.LookPath(filepath.Join(dir, name)); err == nil {
			return append([]string{path}, w.Command[1:]...), nil
		}
	}
	return nil, fmt.Errorf("resolve worker: %w", exec.ErrNotFound)
}

func (w *process) runGroup(cmd *exec.Cmd, deadline time.Time, root *os.Root, closeLogs func() error) error {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return errors.Join(context.DeadlineExceeded, closeLogs())
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	// An escaped process can hold a pipe open even after the group exits.
	cmd.WaitDelay = 250 * time.Millisecond
	evidence, err := root.OpenFile("worker.json", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return errors.Join(fmt.Errorf("reserve worker evidence: %w", err), closeLogs())
	}
	if err := cmd.Start(); err != nil {
		return errors.Join(fmt.Errorf("start worker: %w", err), evidence.Close(), closeLogs())
	}
	w.started = time.Now().UTC()
	pid := cmd.Process.Pid
	// Wait would release the leader PID, allowing reuse before the last signal.
	exited := make(chan error, 1)
	finished := make(chan time.Time, 1)
	go func() {
		err := observeWorkerExit(pid)
		if err == nil {
			finished <- time.Now().UTC()
		}
		exited <- err
	}()
	evidenceErr := recordProcess(evidence, root, pid, w.started)
	stopped := awaitGroup(exited, timer.C, func(expired bool) error { return stopGroup(pid, expired, exited) })
	reaped := reapWorker(cmd, closeLogs)
	select {
	case w.finished = <-finished:
	default:
	}
	return errors.Join(evidenceErr, stopped, reaped)
}

func awaitGroup(exited <-chan error, expired <-chan time.Time, stop func(bool) error) error {
	select {
	case err := <-exited:
		if errors.Is(err, syscall.ECHILD) {
			return errors.Join(ErrUncertain, err)
		}
		return errors.Join(err, stop(false))
	case <-expired:
		return errors.Join(context.DeadlineExceeded, stop(true))
	}
}

func stopGroup(pid int, expired bool, exited <-chan error) error {
	if err := syscall.Kill(-pid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return errors.Join(ErrUncertain, err)
	}
	// The unreaped leader keeps the group addressable even with no children.
	// On ordinary exit give stragglers a short chance to handle TERM.
	const drain = 100 * time.Millisecond
	if expired {
		select {
		case <-time.After(10 * time.Second):
		case err := <-exited:
			if errors.Is(err, syscall.ECHILD) {
				return errors.Join(ErrUncertain, err)
			}
			<-time.After(drain)
		}
	} else {
		<-time.After(drain)
	}
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return errors.Join(ErrUncertain, err)
	}
	return nil
}

func reapWorker(cmd *exec.Cmd, closeLogs func() error) error {
	done := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		if errors.Is(err, exec.ErrWaitDelay) {
			err = nil
		}
		done <- errors.Join(err, closeLogs())
	}()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case err := <-done:
		for !errors.Is(syscall.Kill(-cmd.Process.Pid, 0), syscall.ESRCH) {
			select {
			case <-timer.C:
				return errors.Join(err, ErrUncertain)
			case <-time.After(20 * time.Millisecond):
			}
		}
		return err
	case <-timer.C:
		return ErrUncertain
	}
}

// These identifiers are operator evidence only, never authority to signal.
func recordProcess(file *os.File, root *os.Root, pid int, started time.Time) error {
	err := json.NewEncoder(file).Encode(runner.WorkerEvidence{PID: pid, PGID: pid, StartedAt: started})
	if err := errors.Join(err, file.Sync(), file.Close()); err != nil {
		return fmt.Errorf("record worker identity: %w", err)
	}
	dir, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("open attempt directory: %w", err)
	}
	return errors.Join(dir.Sync(), dir.Close())
}
