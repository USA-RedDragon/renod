//go:build !linux && !darwin

package local

import (
	"errors"
	"time"

	"github.com/USA-RedDragon/renod/internal/vcs"
)

var errUnsupportedWorker = errors.New("local workers require Linux or macOS")

// CheckNode refuses local execution on unsupported systems.
func CheckNode() error { return errUnsupportedWorker }

// Execute refuses local execution on unsupported systems.
func (Worker) Execute(string, string, vcs.Credential, time.Time) error { return errUnsupportedWorker }
