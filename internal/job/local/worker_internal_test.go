//go:build linux || darwin

package local

import (
	"context"
	"errors"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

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
