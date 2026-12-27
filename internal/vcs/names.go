package vcs

import (
	"regexp"
	"strings"
)

// Names validates repository paths and gives equivalent names a single key.
// Canonical must also preserve glob syntax when applied to a filter pattern.
type Names struct {
	Valid     func(string) bool
	Canonical func(string) string
}

var ownerRepository = regexp.MustCompile(`^[A-Za-z0-9_-]+/[A-Za-z0-9._-]+$`)

// OwnerNames is the original case-insensitive owner/repository convention.
func OwnerNames() Names {
	return Names{Canonical: strings.ToLower, Valid: func(name string) bool {
		return ownerRepository.MatchString(name) && !strings.HasSuffix(name, "/.") && !strings.HasSuffix(name, "/..")
	}}
}
