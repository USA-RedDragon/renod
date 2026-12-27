// Package filter selects the repositories that Renovate runs on.
package filter

import (
	"path"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// Filter selects repositories by name and state.
type Filter struct {
	names vcs.Names
	globs []string
	forks bool
}

// New returns a filter for owner/name globs. Matching ignores case.
func New(globs []string, forks bool) *Filter {
	return NewWithNames(globs, forks, vcs.OwnerNames())
}

// NewWithNames uses the provider’s comparison rules for globs and paths.
func NewWithNames(globs []string, forks bool, names vcs.Names) *Filter {
	lower := make([]string, len(globs))
	for i, glob := range globs {
		lower[i] = names.Canonical(glob)
	}
	return &Filter{names: names, globs: lower, forks: forks}
}

// Match reports whether Renovate runs on the repository.
func (f *Filter) Match(repo vcs.Repository) bool {
	if repo.Archived || repo.Disabled || (repo.Fork && !f.forks) {
		return false
	}
	return f.Allows(repo.FullName)
}

// Allows checks a name before any provider requests.
func (f *Filter) Allows(repository string) bool {
	if !f.names.Valid(repository) {
		return false
	}
	name := f.names.Canonical(repository)
	for _, glob := range f.globs {
		if ok, err := path.Match(glob, name); err == nil && ok {
			return true
		}
	}
	return false
}
