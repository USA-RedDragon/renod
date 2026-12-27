//go:build !linux && !darwin

package local

import (
	"errors"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

var errUnsupportedWorker = errors.New("local workers require Linux or macOS")

// Execute refuses local execution on unsupported systems.
func (Worker) Execute(string, string, vcs.Credential, time.Time) error { return errUnsupportedWorker }
