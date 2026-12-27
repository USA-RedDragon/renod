// Package forgejo selects the native Forgejo protocol.
package forgejo

import "github.com/USA-RedDragon/renovate-server/internal/vcs/forgeapi"

// Protocol uses Forgejo headers rather than compatibility aliases.
func Protocol() forgeapi.Protocol {
	return forgeapi.Protocol{Name: "forgejo", Signature: "X-Forgejo-Signature", Event: "X-Forgejo-Event", EventType: "X-Forgejo-Event-Type"}
}
