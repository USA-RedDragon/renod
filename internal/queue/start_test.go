package queue_test

import (
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

func TestPromotedStartMetric(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		job.Annotations["renovate-server/trigger"] = string(queue.TriggerManual)
		if err := e.client.Tracker().Update(a.GetResource(), &job, namespace); err != nil {
			t.Fatal(err)
		}
		return false, nil, nil
	})
	e.reconcile()
	if testutil.ToFloat64(e.metrics.RunsStarted.WithLabelValues(string(queue.TriggerManual))) != 1 {
		t.Error("counted promoted run as scheduled")
	}
}
