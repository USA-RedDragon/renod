// Package vcs holds the values shared by repository providers and their consumers.
package vcs

import (
	"errors"
	"time"
)

// ErrNotAccessible means a repository can no longer be run, not a temporary API failure.
var ErrNotAccessible = errors.New("repository is not accessible")

// Repository is the metadata needed to select a repository for a run.
type Repository struct {
	FullName string
	Archived bool
	Disabled bool
	Fork     bool
}

// Platform supplies the Renovate environment and default run deadline.
type Platform struct {
	Name, Endpoint string
	Deadline       time.Duration
}

// Credential is persisted verbatim and returned to its issuer for cleanup.
type Credential struct {
	Value, ExpiresBy string
}
