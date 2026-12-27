// Package filter selects the repositories that Renovate runs on.
package filter

import (
	"path"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/github"
)

// Filter selects repositories by name and state.
type Filter struct {
	globs []string
	forks bool
}

// New returns a filter for owner/name globs. Matching ignores case.
func New(globs []string, forks bool) *Filter {
	lower := make([]string, len(globs))
	for i, glob := range globs {
		lower[i] = strings.ToLower(glob)
	}
	return &Filter{globs: lower, forks: forks}
}

// Match reports whether Renovate runs on the repository.
func (f *Filter) Match(repo github.Repository) bool {
	if repo.Archived || repo.Disabled || (repo.Fork && !f.forks) {
		return false
	}
	name := strings.ToLower(repo.FullName)
	for _, glob := range f.globs {
		if ok, err := path.Match(glob, name); err == nil && ok {
			return true
		}
	}
	return false
}
