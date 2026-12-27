package gitlab

import (
	"strings"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// Name is the Renovate platform identifier.
const Name = "gitlab"

// Names supplies GitLab's case-insensitive, subgroup-aware path rules.
func Names() vcs.Names {
	return vcs.Names{Valid: ValidRepository, Canonical: strings.ToLower}
}

// Platform returns the Renovate API endpoint and finite run deadline.
func Platform(raw string) (vcs.Platform, error) {
	endpoint, err := Endpoint(raw)
	if err != nil {
		return vcs.Platform{}, err
	}
	return vcs.Platform{Name: Name, Endpoint: endpoint, Deadline: time.Hour}, nil
}
