package job

import (
	"context"
	"errors"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
)

func observeDuration(metric prometheus.Observer, start, finish time.Time) {
	if !start.IsZero() && !finish.IsZero() && !finish.Before(start) {
		metric.Observe(finish.Sub(start).Seconds())
	}
}

func (q *Controller) recordCleanupFailure(ctx context.Context, err error) {
	// The cleanup budget expiring is a failed attempt; ending the leader's
	// context is not.
	if !errors.Is(err, context.Canceled) && !errors.Is(err, ctx.Err()) && !errors.Is(err, vcs.ErrReleaseDeferred) {
		q.metrics.CredentialReleaseFailures.Inc()
	}
}
