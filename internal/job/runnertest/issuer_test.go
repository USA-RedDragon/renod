package runnertest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/runnertest"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

func TestIssuer(t *testing.T) {
	t.Parallel()
	const repo = "example-org/project"
	issuer := &runnertest.Recorder{Lifetime: -time.Minute}
	first, err := issuer.Acquire(t.Context(), repo)
	if err != nil || first.Value == "" {
		t.Fatal("missing credential")
	}
	if expiry, err := time.Parse(time.RFC3339Nano, first.ExpiresBy); err != nil || !expiry.Before(time.Now()) {
		t.Fatal("credential should be expired")
	}
	second, err := issuer.Acquire(t.Context(), repo)
	if err != nil || second.Value == first.Value {
		t.Fatal("credential not unique")
	}
	issuer.Discard(t.Context(), first)
	issuer.OnRelease = func(context.Context, vcs.Credential) error { return context.DeadlineExceeded }
	if !errors.Is(issuer.Release(t.Context(), second), context.DeadlineExceeded) {
		t.Fatal("release failure not injected")
	}
	issuer.OnAcquire = func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() }
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := issuer.Acquire(ctx, repo); !errors.Is(err, context.Canceled) {
		t.Fatal("acquire not canceled")
	}
	calls := issuer.Calls()
	if len(calls.Acquired) != 2 || calls.Acquired[0] != first || calls.Acquired[1] != second || len(calls.Released) != 1 || calls.Released[0] != second || len(calls.Discarded) != 1 || calls.Discarded[0] != first {
		t.Fatal("credential calls not recorded in order")
	}
	calls.Acquired[0] = second
	if issuer.Calls().Acquired[0] != first {
		t.Fatal("caller modified recorder state")
	}
}
