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

	"github.com/USA-RedDragon/renod/internal/job/host/runner"
	"github.com/USA-RedDragon/renod/internal/job/worker"
	"github.com/USA-RedDragon/renod/internal/vcs"
)

const workerPath = "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"

var errInvalidWorker = errors.New("invalid worker settings")

type process struct {
	Worker
	started, finished time.Time
	retryOnRateLimit  bool
	nodePath          string
}

// Execute runs one worker in a fresh private tree under the claimed attempt.
func (w Worker) Execute(dir, repository string, credential vcs.Credential, deadline time.Time) error {
	_, err := (&process{Worker: w}).execute(dir, repository, credential, deadline)
	return err
}

func (w *process) execute(dir, repository string, credential vcs.Credential, deadline time.Time) (bool, error) {
	if !time.Now().Before(deadline) {
		return false, context.DeadlineExceeded
	}
	if !filepath.IsAbs(dir) || (w.Config != "" && !filepath.IsAbs(w.Config)) {
		return false, errInvalidWorker
	}
	scratch := filepath.Join(dir, "scratch")
	if err := os.Mkdir(scratch, 0o700); err != nil {
		return false, fmt.Errorf("create worker scratch: %w", err)
	}
	rateLimited, err := w.run(scratch, repository, credential, deadline)
	if cleanupErr := os.RemoveAll(scratch); cleanupErr != nil {
		return false, errors.Join(err, fmt.Errorf("remove worker scratch: %w", cleanupErr))
	}
	return rateLimited, err
}

func (w *process) run(scratch, repository string, credential vcs.Credential, deadline time.Time) (bool, error) {
	for _, name := range []string{"home", "tmp", "cache", "work"} {
		if err := os.Mkdir(filepath.Join(scratch, name), 0o700); err != nil {
			return false, fmt.Errorf("create worker directory: %w", err)
		}
	}
	env, err := w.environment(scratch, repository, credential)
	if err != nil {
		return false, err
	}
	argv, err := w.argv()
	if err != nil {
		return false, err
	}
	root, err := os.OpenRoot(filepath.Dir(scratch))
	if err != nil {
		return false, fmt.Errorf("open attempt: %w", err)
	}
	stdout, err := openWorkerLog(root, "stdout.log")
	if err != nil {
		return false, errors.Join(fmt.Errorf("open stdout: %w", err), root.Close())
	}
	stderr, err := openWorkerLog(root, "stderr.log")
	if err != nil {
		return false, errors.Join(fmt.Errorf("open stderr: %w", err), stdout.Close(), root.Close())
	}
	closeLogs := func() error { return errors.Join(stdout.Close(), stderr.Close(), root.Close()) }
	cmd := &exec.Cmd{
		Path: argv[0], Args: argv, Env: env, Stdout: stdout, Stderr: stderr,
		Dir:         filepath.Join(scratch, "work"),
		SysProcAttr: &syscall.SysProcAttr{Setpgid: true},
	}
	if w.retryOnRateLimit {
		node, err := resolveNode(w.nodePath)
		if err != nil {
			_, logErr := fmt.Fprintln(stderr, err)
			return false, errors.Join(err, logErr, closeLogs())
		}
		cmd.Path, cmd.Args = node, worker.Wrap(node, argv)
		// A nonzero exit can mask a log-drain timeout in exec.Cmd.Wait.
		cmd.Stdout, err = stdout.pipe()
		if err != nil {
			return false, errors.Join(err, closeLogs())
		}
		cmd.Stderr, err = stderr.pipe()
		if err != nil {
			return false, errors.Join(err, closeLogs())
		}
	}
	closeWriters := func() error { return errors.Join(stdout.closeWriter(), stderr.closeWriter()) }
	rateLimited, err := w.runGroup(cmd, deadline, root, closeWriters, closeLogs)
	if err != nil {
		return false, fmt.Errorf("run worker: %w", err)
	}
	return rateLimited, nil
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
	path, err := lookupExecutable(workerPath, name)
	if err != nil {
		return nil, fmt.Errorf("resolve worker: %w", err)
	}
	return append([]string{path}, w.Command[1:]...), nil
}

func lookupExecutable(pathList, name string) (string, error) {
	for _, dir := range filepath.SplitList(pathList) {
		if !filepath.IsAbs(dir) {
			continue
		}
		if path, err := exec.LookPath(filepath.Join(dir, name)); err == nil {
			return path, nil
		}
	}
	return "", exec.ErrNotFound
}

// CheckNode verifies the local rate-limit wrapper can start without inheriting PATH.
func CheckNode() error {
	_, err := resolveNode(workerPath)
	return err
}

func resolveNode(nodePath string) (string, error) {
	path, err := lookupExecutable(nodePath, "node")
	if err != nil {
		return "", fmt.Errorf("resolve node for rate-limit retry from local worker PATH: %w", err)
	}
	return path, nil
}

func (w *process) runGroup(cmd *exec.Cmd, deadline time.Time, root *os.Root, closeWriters, closeLogs func() error) (bool, error) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return false, errors.Join(context.DeadlineExceeded, closeLogs())
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	// An escaped process can hold a pipe open even after the group exits.
	cmd.WaitDelay = 250 * time.Millisecond
	evidence, err := root.OpenFile("worker.json", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return false, errors.Join(fmt.Errorf("reserve worker evidence: %w", err), closeLogs())
	}
	if err := cmd.Start(); err != nil {
		return false, errors.Join(fmt.Errorf("start worker: %w", err), evidence.Close(), closeLogs())
	}
	w.started = time.Now().UTC()
	writerErr := closeWriters()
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
	otherErr := errors.Join(writerErr, evidenceErr, stopped, reaped.cleanupErr)
	cleanExit := otherErr == nil && !w.finished.IsZero() && w.finished.Before(deadline)
	if w.retryOnRateLimit && cleanExit && reaped.state.ExitCode() == worker.RateLimitExitCode {
		return true, nil
	}
	return false, errors.Join(reaped.waitErr, otherErr)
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

type reapedWorker struct {
	state               *os.ProcessState
	waitErr, cleanupErr error
}

func reapWorker(cmd *exec.Cmd, closeLogs func() error) reapedWorker {
	done := make(chan reapedWorker, 1)
	go func() {
		err := cmd.Wait()
		if errors.Is(err, exec.ErrWaitDelay) {
			err = nil
		}
		done <- reapedWorker{state: cmd.ProcessState, waitErr: err, cleanupErr: closeLogs()}
	}()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case result := <-done:
		for !errors.Is(syscall.Kill(-cmd.Process.Pid, 0), syscall.ESRCH) {
			select {
			case <-timer.C:
				return reapedWorker{waitErr: result.waitErr, cleanupErr: errors.Join(result.cleanupErr, ErrUncertain)}
			case <-time.After(20 * time.Millisecond):
			}
		}
		return result
	case <-timer.C:
		return reapedWorker{cleanupErr: ErrUncertain}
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
