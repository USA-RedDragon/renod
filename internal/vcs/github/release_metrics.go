package github

import "github.com/USA-RedDragon/renovate-server/internal/vcs"

func (c *Client) beginRevocationMetrics(done <-chan struct{}) {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	c.revocationMetricsDone = done
	c.sharedPendingMetrics = make(map[vcs.Credential]struct{})
	c.publishPendingRevocations()
}

func (c *Client) endRevocationMetrics() {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	c.revocationMetricsDone = nil
	c.sharedPendingMetrics = nil
	c.metrics.SetTransientCredentialReleasesPending(0)
}

func (c *Client) observeSharedPending(entries []vcs.Credential) {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	if c.sharedPendingMetrics == nil {
		return
	}
	clear(c.sharedPendingMetrics)
	for _, credential := range entries {
		c.sharedPendingMetrics[credential] = struct{}{}
	}
	c.publishPendingRevocations()
}

// The caller holds revokeMu so transitions between the local and shared sets
// are never visible as a drop or a double count.
func (c *Client) publishPendingRevocations() {
	if c.sharedPendingMetrics == nil {
		return
	}
	select {
	case <-c.revocationMetricsDone:
		return
	default:
	}
	unique := make(map[string]struct{}, len(c.sharedPendingMetrics))
	for credential := range c.sharedPendingMetrics {
		if !expiredCredential(credential) {
			unique[credential.Value] = struct{}{}
		}
	}
	for credential, state := range c.pending {
		if state.unsaved && !expiredCredential(credential) {
			unique[credential.Value] = struct{}{}
		}
	}
	c.metrics.SetTransientCredentialReleasesPending(len(unique))
}
