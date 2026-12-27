package queue_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestRetryWithoutJobEvent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		const repo = "example-org/retry"
		e.manual(repo, nil)
		e.tokens.errs[repo] = errors.New("unavailable")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go e.queue.Run(ctx, 5*time.Minute, func(error) {})
		synctest.Wait()
		delete(e.tokens.errs, repo)
		time.Sleep(time.Minute - time.Millisecond)
		synctest.Wait()
		if len(e.tokens.minted) != 1 || e.running(repo) != 0 {
			t.Fatalf("expected a single failed start, got %v", e.tokens.minted)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if e.running(repo) != 1 {
			t.Fatal("failed start not retried at the one-minute deadline")
		}
	})
}
