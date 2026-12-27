package job

import (
	"hash/fnv"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

// NextRetry returns the durable eligibility time of the next automatic attempt.
func (r Run) NextRetry() (time.Time, bool) {
	const maxRetries = 2
	if !r.Retryable || !r.Failed || r.Settled || r.CleanupPending || r.PendingRerun || r.State != queue.Finished || r.FinishedAt.IsZero() || r.RetryCount < 0 || r.RetryCount >= maxRetries {
		return time.Time{}, false
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(r.ID))
	delay := (5 * time.Minute) << r.RetryCount
	jitter := time.Duration(h.Sum64() % uint64(time.Minute))
	return r.FinishedAt.Add(delay + jitter), true
}
