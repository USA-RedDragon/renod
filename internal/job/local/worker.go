package local

import (
	"errors"

	"github.com/USA-RedDragon/renod/internal/vcs"
)

// ErrUncertain means the worker process group may still be active.
var ErrUncertain = errors.New("worker process group termination unconfirmed")

// Worker contains the frozen execution settings for one local attempt.
type Worker struct {
	Command  []string
	Env      map[string]string
	Config   string
	Platform vcs.Platform
}
