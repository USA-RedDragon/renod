//go:build !linux && !darwin

package local

import (
	"context"
	"errors"
	"os"

	"github.com/USA-RedDragon/renod/internal/job/host/runner"
)

func spawn(context.Context, string, runner.Ticket, *os.File) error { return errors.ErrUnsupported }
func Supervise([]string) error                                     { return errors.ErrUnsupported }
