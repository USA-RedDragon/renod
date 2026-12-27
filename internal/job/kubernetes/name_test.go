package kubernetes_test

import (
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

func TestJobName(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ repo, name string }{
		{"Example-Org/_My.App", "renovate-my-app-a15404ebc5c006c2"},
		{"example-org/...", "renovate-561ac0cbd9cb84ef"},
	} {
		t.Run(tc.repo, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 1)
			e.enqueue(tc.repo, queue.TriggerManual, queue.Queued)
			jobs := e.jobs(tc.repo)
			if len(jobs) != 1 || jobs[0].Name != tc.name {
				t.Fatalf("expected a single Job named %q, got %v", tc.name, jobs)
			}
		})
	}
}
