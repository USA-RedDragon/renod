//go:build linux || darwin

package runner

import (
	"context"

	"github.com/USA-RedDragon/renovate-server/internal/job/host"
)

func ClaimForBoot(ctx context.Context, store *host.Store, t Ticket, boot string) (Execution, error) {
	return t.claim(ctx, store, boot)
}

func SetBoot(q *Runner, boot string) { q.boot = boot }
