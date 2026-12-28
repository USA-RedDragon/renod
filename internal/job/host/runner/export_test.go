//go:build linux || darwin

package runner

import (
	"context"

	"github.com/USA-RedDragon/renod/internal/job/host"
)

func ClaimForBoot(ctx context.Context, store *host.Store, t Ticket, boot string) (Execution, error) {
	return t.claim(ctx, store, boot)
}

func SetBoot(q *Runner, boot string) { q.boot = boot }
