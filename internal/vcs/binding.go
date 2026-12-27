package vcs

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Binding identifies a single forge and issuer, independently of key rotation.
// Principal is a non-secret account or App ID, never a token or a token hash.
type Binding struct {
	Instance, Principal string
	AdoptLegacy         bool
}

// NewBinding includes the full instance base path in the queue identity.
func NewBinding(platform Platform, principal string, adoptLegacy bool) Binding {
	sum := sha256.Sum256([]byte(platform.Name + "\x00" + strings.TrimRight(platform.Endpoint, "/")))
	return Binding{Instance: hex.EncodeToString(sum[:16]), Principal: principal, AdoptLegacy: adoptLegacy}
}
