// Package local launches trusted development workers in detached supervisors.
package local

import (
	"context"
	"os"

	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
)

// Supervisor is the private re-exec entry point. It never loads server config.
const Supervisor = "__local-supervisor"

func Launch(dir string) runner.Launch {
	return func(ctx context.Context, ticket runner.Ticket, lock *os.File) error {
		return spawn(ctx, dir, ticket, lock)
	}
}
