package kubernetes_test

import (
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

func TestFinishedJobsAreNotKeptByDefault(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	const repo = "example-org/no-history"
	e.enqueue(repo, queue.TriggerManual, queue.Queued)
	ttl := e.jobs(repo)[0].Spec.TTLSecondsAfterFinished
	if ttl == nil || *ttl != 0 {
		t.Errorf("ttlSecondsAfterFinished = %v, want 0", ttl)
	}
}
