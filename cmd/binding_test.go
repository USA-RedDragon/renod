package cmd_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/cmd"
)

func TestPrincipalRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		attempts := 0
		id, err := cmd.ResolvePrincipal(t.Context(), func(ctx context.Context) (int64, error) {
			attempts++
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) != 30*time.Second {
				t.Fatal("missing attempt deadline")
			}
			if attempts == 1 {
				return 0, errors.New("unavailable")
			}
			return 17, nil
		})
		if err != nil || id != "17" || time.Since(start) != time.Second {
			t.Fatalf("binding: %s %v attempts=%d", id, err, attempts)
		}
		_, err = cmd.ResolvePrincipal(t.Context(), func(context.Context) (int64, error) { return 0, nil })
		if err == nil || time.Since(start) != time.Second {
			t.Fatal("missing user ID accepted or retried")
		}
	})
}
