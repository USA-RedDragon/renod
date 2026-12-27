package queue_test

import (
	"errors"
	"io"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

func TestRejectedStartRemovesSecret(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(a.GetResource().GroupResource(), job.Name, errors.New("patch denied"))
	})
	if err := e.queue.Reconcile(t.Context()); err == nil {
		t.Fatal("expected failed start")
	}
	if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), job.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("token left after rejected start: %v", err)
	}
}

func TestRefreshTokenAfterRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	job := e.jobs(recoveryRepo)[0]
	secrets := e.client.CoreV1().Secrets(namespace)
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: job.Name}, StringData: map[string]string{"token": "expired"}}
	if _, err := secrets.Create(t.Context(), secret, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	e.restart(manifest, 1)
	e.reconcile()
	got, err := secrets.Get(t.Context(), job.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.StringData["token"] != "token-of-"+recoveryRepo || e.running(recoveryRepo) != 1 {
		t.Fatal("stale token not replaced")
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
