//go:build !linux && !darwin

package local

import (
	"context"
	"errors"
	"os"

	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
)

func spawn(context.Context, string, runner.Ticket, *os.File) error { return errors.ErrUnsupported }
func Supervise([]string) error                                     { return errors.ErrUnsupported }
