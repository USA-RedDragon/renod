//go:build linux || darwin

package local

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
)

func spawn(ctx context.Context, dir string, ticket runner.Ticket, lock *os.File) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	ack, notify, err := os.Pipe()
	if err != nil {
		return err
	}
	defer ack.Close()
	defer notify.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	cmd := &exec.Cmd{Path: exe, Args: []string{exe, Supervisor, dir, ticket.Name, ticket.Attempt}, Dir: dir, Env: []string{}, ExtraFiles: []*os.File{lock, notify}, SysProcAttr: &syscall.SysProcAttr{Setsid: true}}
	if err := cmd.Start(); err != nil {
		return err
	}
	go func() { _ = cmd.Wait() }()
	if err := notify.Close(); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = ack.Close() })
	defer stop()
	var ready [1]byte
	_, err = io.ReadFull(ack, ready[:])
	return errors.Join(ctx.Err(), err)
}

func inherited(dir string, ticket runner.Ticket, lock, notify *os.File) error {
	info, err := lock.Stat()
	if err != nil {
		return err
	}
	pipe, err := notify.Stat()
	if err != nil {
		return err
	}
	path := filepath.Join(dir, ticket.Dir(), "attempt.lock")
	expected, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if pipe.Mode()&os.ModeNamedPipe == 0 || !info.Mode().IsRegular() || !os.SameFile(info, expected) {
		return errors.New("invalid supervisor descriptors")
	}
	return syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

// Supervise owns the deadline and the attempt lock independently of the server.
func Supervise(args []string) error {
	return supervise(args, workerPath)
}

func supervise(args []string, nodePath string) error {
	if len(args) != 3 {
		return errors.New("missing supervisor arguments")
	}
	dir, ticket := args[0], runner.Ticket{Name: args[1], Attempt: args[2]}
	syscall.CloseOnExec(3)
	syscall.CloseOnExec(4)
	lock, notify := os.NewFile(3, "attempt.lock"), os.NewFile(4, "ack")
	defer lock.Close()
	defer notify.Close()
	if err := inherited(dir, ticket, lock, notify); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	store, err := host.Open(ctx, dir, "local")
	if err != nil {
		return err
	}
	run, err := ticket.Claim(ctx, store)
	if err != nil {
		return err
	}
	// Losing the parent after claim must not cancel execution.
	_, _ = notify.Write([]byte{1})
	_ = notify.Close()
	worker := process{
		Worker:           Worker{Command: run.Command, Env: run.Env, Config: run.Config, Platform: run.Platform},
		retryOnRateLimit: run.RetryOnRateLimit,
		nodePath:         nodePath,
	}
	rateLimited, err := worker.execute(filepath.Join(dir, ticket.Dir()), run.Repository, run.Credential, run.Deadline)
	if errors.Is(err, ErrUncertain) {
		return err
	}
	if rateLimited {
		return ticket.FinishRateLimitedAt(context.Background(), store, worker.started, worker.finished)
	}
	return ticket.FinishAt(context.Background(), store, err != nil, worker.started, worker.finished)
}
