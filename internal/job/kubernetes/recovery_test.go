package kubernetes_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const recoveryRepo = "test/recovery"

func (e *env) restart(text string, limit int) {
	e.t.Helper()
	tmpl, err := kubernetes.ParseTemplate([]byte(text), testPlatform())
	if err != nil {
		e.t.Fatal(err)
	}
	e.registry = prometheus.NewRegistry()
	e.metrics = metrics.New(e.registry)
	e.runner = kubernetes.New(e.client.BatchV1().Jobs(namespace), e.client.BatchV1().Jobs(namespace), e.client.CoreV1().Secrets(namespace), e.client.CoordinationV1().Leases(namespace), tmpl, e.tokens)
	e.queue = job.New(e.runner, e.tokens, limit, e.metrics)
}

func TestTTLAfterRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.restart(strings.Replace(manifest, "  template:", "  ttlSecondsAfterFinished: 0\n  template:", 1), 1)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	e.reconcile()
	e.enqueue(recoveryRepo, queue.TriggerWebhook, queue.Rerun)
	name := e.finish(recoveryRepo, batchv1.JobComplete)
	jobs := e.client.BatchV1().Jobs(namespace)
	if ttl := e.jobs(recoveryRepo)[0].Spec.TTLSecondsAfterFinished; ttl != nil && *ttl == 0 {
		if err := jobs.Delete(t.Context(), name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	e.restart(manifest, 1)
	e.reconcile()
	if e.running(recoveryRepo) != 1 {
		t.Fatal("TTL controller removed pending rerun")
	}
	job, err := jobs.Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if ttl := job.Spec.TTLSecondsAfterFinished; ttl == nil || *ttl != 0 {
		t.Error("did not restore original TTL")
	}
	if testutil.ToFloat64(e.metrics.Running) != 1 || testutil.ToFloat64(e.metrics.Queued) != 0 {
		t.Error("wrong gauges after restart")
	}
}

func TestSettleFailureDoesNotReplayRerun(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 2)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	e.reconcile()
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Rerun)
	name := e.finish(recoveryRepo, batchv1.JobComplete)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	const other = "test/other"
	e.enqueue(other, queue.TriggerSchedule, queue.Queued)
	failed := errors.New("settle failed")
	block := true
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if p, ok := a.(clienttesting.PatchAction); ok && p.GetName() == name && block {
			return true, nil, failed
		}
		return false, nil, nil
	})
	if err := e.queue.Reconcile(t.Context()); !errors.Is(err, failed) {
		t.Fatalf("got %v, want settlement failure", err)
	}
	if e.running(other) != 1 {
		t.Fatal("unrelated repository blocked")
	}
	block = false
	e.restart(manifest, 2)
	e.reconcile()
	if e.running(recoveryRepo) != 1 {
		t.Fatal("missing rerun")
	}
	for _, job := range e.jobs(recoveryRepo) {
		if active(&job) && job.Annotations["renovate-server/trigger"] != string(queue.TriggerManual) {
			t.Fatal("did not promote queued job")
		}
	}
	e.finish(recoveryRepo, batchv1.JobComplete)
	e.reconcile()
	if len(e.jobs(recoveryRepo)) != 2 {
		t.Error("settlement retry duplicated a rerun")
	}
}

func TestFinishedBetweenPasses(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	e.reconcile()
	e.enqueue(recoveryRepo, queue.TriggerWebhook, queue.Rerun)
	e.finish(recoveryRepo, batchv1.JobComplete)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.reconcile()
	e.finish(recoveryRepo, batchv1.JobComplete)
	e.reconcile()
	if len(e.jobs(recoveryRepo)) != 2 {
		t.Error("rerun did not coalesce")
	}
}

func TestFailedRerunDeletesFinishedToken(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	e.reconcile()
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Rerun)
	name := e.finish(recoveryRepo, batchv1.JobComplete)
	failed := errors.New("create rejected")
	e.client.PrependReactor("create", "jobs", func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, failed })
	if err := e.queue.Reconcile(t.Context()); !errors.Is(err, failed) {
		t.Fatal("expected failed rerun")
	}
	if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Error("finished token retained while rerun blocked")
	}
}
