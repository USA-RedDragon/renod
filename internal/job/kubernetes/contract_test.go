package kubernetes_test

import (
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job/runnertest"
)

func TestRunnerContract(t *testing.T) {
	t.Parallel()
	runnertest.Run(t, newFixture)
	runnertest.Handoff(t, newFixture)
}
