package github

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
)

const rateLimitRemaining = "X-RateLimit-Remaining"

type apiClient struct {
	*http.Client
	metrics *metrics.Metrics
	scope   string
}

func responseRateLimited(resp *http.Response, body string) bool {
	return resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode == http.StatusForbidden &&
		(resp.Header.Get("Retry-After") != "" || resp.Header.Get(rateLimitRemaining) == "0" || strings.Contains(strings.ToLower(body), "secondary rate limit")))
}

func (c apiClient) observe(resp *http.Response, limited bool) {
	if c.metrics == nil {
		return
	}
	if resp != nil {
		if remaining, err := strconv.ParseUint(resp.Header.Get(rateLimitRemaining), 10, 64); err == nil {
			c.metrics.GitHubRateLimitRemaining.WithLabelValues(c.scope).Set(float64(remaining))
		}
	}
	outcome := "client_error"
	switch {
	case resp == nil:
		outcome = "transport_error"
	case limited:
		outcome = "rate_limited"
	case resp.StatusCode >= http.StatusInternalServerError:
		outcome = "server_error"
	case resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices:
		outcome = "success"
	}
	c.metrics.VCSAPIRequests.WithLabelValues("github", outcome).Inc()
}
