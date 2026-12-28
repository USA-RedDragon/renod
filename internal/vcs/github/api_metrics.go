package github

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const rateLimitRemaining = "X-RateLimit-Remaining"

// Observer records request outcomes, the App quota and transient credential cleanup.
type Observer interface {
	ObserveVCSRequest(provider, outcome string)
	ObserveGitHubAppQuota(remaining uint64)
	RecordTransientCredentialReleaseFailure()
	SetTransientCredentialReleasesPending(count int)
}

type apiClient struct {
	*http.Client
	metrics Observer
	app     bool
}

func responseRateLimited(resp *http.Response, body string) bool {
	return resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode == http.StatusForbidden &&
		(resp.Header.Get("Retry-After") != "" || resp.Header.Get(rateLimitRemaining) == "0" || strings.Contains(strings.ToLower(body), "secondary rate limit")))
}

func (c apiClient) observe(resp *http.Response, limited bool) {
	if c.metrics == nil {
		return
	}
	if c.app && resp != nil {
		if remaining, err := strconv.ParseUint(resp.Header.Get(rateLimitRemaining), 10, 64); err == nil {
			c.metrics.ObserveGitHubAppQuota(remaining)
		}
	}
	c.metrics.ObserveVCSRequest("github", vcs.RequestOutcome(resp, limited))
}
