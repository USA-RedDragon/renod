// Package gitea selects the native Gitea protocol.
package gitea

import "github.com/USA-RedDragon/renovate-server/internal/vcs/forgeapi"

// Protocol uses Gitea headers rather than compatibility aliases.
func Protocol() forgeapi.Protocol {
	return forgeapi.Protocol{Name: "gitea", Signature: "X-Gitea-Signature", Event: "X-Gitea-Event", EventType: "X-Gitea-Event-Type"}
}
