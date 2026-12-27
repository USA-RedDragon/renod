package queue_test

import (
	"errors"
	"io"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

func TestLostStartResponse(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	const other = "test/next"
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.enqueue(other, queue.TriggerSchedule, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if p, ok := a.(clienttesting.PatchAction); ok && p.GetName() == job.Name {
			*job.Spec.Suspend = false
			if err := e.client.Tracker().Update(a.GetResource(), &job, namespace); err != nil {
				t.Fatal(err)
			}
			return true, nil, io.ErrUnexpectedEOF
		}
		return false, nil, nil
	})
	if err := e.queue.Reconcile(t.Context()); err != nil && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if e.running(recoveryRepo) != 1 || e.running(other) != 0 {
		t.Error("lost response exceeded concurrency limit")
	}
	if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), job.Name, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(e.metrics.Running) != 1 || testutil.ToFloat64(e.metrics.Queued) != 1 {
		t.Error("incorrect gauges after lost response")
	}
}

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
