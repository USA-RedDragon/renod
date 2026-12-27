package kubernetes_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const (
	metricRepo      = "example-org/metrics"
	runSeconds      = "renovate_server_run_duration_seconds"
	waitSeconds     = "renovate_server_queue_wait_duration_seconds"
	pendingReleases = "renovate_server_credential_releases_pending"
	releaseFailures = "renovate_server_credential_release_failures_total"
)

func (e *env) assertMetric(name, want string) {
	e.t.Helper()
	record := httptest.NewRecorder()
	promhttp.HandlerFor(e.registry, promhttp.HandlerOpts{}).ServeHTTP(record, httptest.NewRequestWithContext(e.t.Context(), http.MethodGet, "/metrics", nil))
	if record.Code != http.StatusOK {
		e.t.Fatalf("scrape status = %d: %s", record.Code, record.Body)
	}
	for line := range strings.SplitSeq(record.Body.String(), "\n") {
		if value, ok := strings.CutPrefix(line, name+" "); ok {
			if value != want {
				e.t.Errorf("metric %s = %s, want %s", name, value, want)
			}
			return
		}
	}
	e.t.Errorf("missing metric %s (want %s)", name, want)
}

func TestConcurrencyLimitMetric(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 3)
	e.assertMetric("renovate_server_concurrency_limit", "3")
}

func TestQueueWaitMetric(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.enqueue(metricRepo, queue.TriggerManual, queue.Queued)
		time.Sleep(9 * time.Second)
		e.reconcile()
		if j := e.jobs(metricRepo)[0]; j.Status.StartTime != nil || j.Spec.Suspend == nil || *j.Spec.Suspend {
			t.Fatal("expected confirmed resume without Kubernetes status start time")
		}
		e.assertMetric(waitSeconds+"_count", "1")
		e.assertMetric(waitSeconds+"_sum", "9")
		time.Sleep(21 * time.Second)
		e.finish(metricRepo, batchv1.JobComplete)
		e.reconcile()
		e.assertMetric(waitSeconds+"_count", "1")
		e.assertMetric(runSeconds+"_count", "0")
	})
}

func TestRunDurationMetric(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, time.December, 27, 20, 30, 0, 0, time.UTC)
	at := func(offset time.Duration) *metav1.Time {
		stamp := metav1.NewTime(start.Add(offset))
		return &stamp
	}
	for _, tc := range []struct {
		name       string
		condition  batchv1.JobConditionType
		start      *metav1.Time
		transition *metav1.Time
		completion *metav1.Time
		count, sum string
	}{
		{name: "complete", condition: batchv1.JobComplete, start: at(0), transition: at(7 * time.Second), completion: at(5 * time.Second), count: "1", sum: "5"},
		{name: "complete_without_completion_time", condition: batchv1.JobComplete, start: at(0), transition: at(7 * time.Second), count: "1", sum: "7"},
		{name: "failed", condition: batchv1.JobFailed, start: at(0), transition: at(11 * time.Second), completion: at(5 * time.Second), count: "1", sum: "11"},
		{name: "missing_start", condition: batchv1.JobComplete, transition: at(7 * time.Second), count: "0", sum: "0"},
		{name: "missing_finish", condition: batchv1.JobFailed, start: at(0), count: "0", sum: "0"},
		{name: "negative_duration", condition: batchv1.JobFailed, start: at(time.Second), transition: at(0), count: "0", sum: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 1)
			e.enqueue(metricRepo, queue.TriggerManual, queue.Queued)
			e.reconcile()
			j := e.jobs(metricRepo)[0]
			j.Status.StartTime = tc.start
			j.Status.CompletionTime = tc.completion
			condition := batchv1.JobCondition{Type: tc.condition, Status: corev1.ConditionTrue}
			if tc.transition != nil {
				condition.LastTransitionTime = *tc.transition
			}
			j.Status.Conditions = []batchv1.JobCondition{
				{Type: batchv1.JobFailureTarget, Status: corev1.ConditionTrue, LastTransitionTime: *at(3 * time.Second)},
				condition,
			}
			if _, err := e.client.BatchV1().Jobs(namespace).UpdateStatus(t.Context(), &j, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			e.reconcile()
			e.reconcile()
			e.assertMetric(runSeconds+"_count", tc.count)
			e.assertMetric(runSeconds+"_sum", tc.sum)
		})
	}
}

func TestCredentialCleanupMetrics(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, verb, count string
		err               error
	}{
		{name: "secret_read", verb: "get", err: io.ErrUnexpectedEOF, count: "1"},
		{name: "secret_delete", verb: deleteSecretVerb, err: io.ErrUnexpectedEOF, count: "1"},
		{name: "release_budget_expired", err: context.DeadlineExceeded, count: "1"},
		{name: "release_cancelled", err: context.Canceled, count: "0"},
		{name: "release_paused", err: vcs.ErrReleaseDeferred, count: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				e := newEnv(t, 2)
				e.enqueue(metricRepo, queue.TriggerManual, queue.Queued)
				e.reconcile()
				e.finish(metricRepo, batchv1.JobComplete)
				e.assertMetric(pendingReleases, "0")
				dispatchErr := tc.err
				if tc.verb != "" {
					e.client.PrependReactor(tc.verb, "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
						return dispatchErr != nil, nil, dispatchErr
					})
				} else {
					e.tokens.revokeErr = tc.err
				}
				if err := e.queue.Reconcile(t.Context()); !errors.Is(err, tc.err) {
					t.Fatalf("cleanup error = %v, want %v", err, tc.err)
				}
				e.assertMetric(releaseFailures, tc.count)
				e.assertMetric(pendingReleases, "1")
				dispatchErr, e.tokens.revokeErr = nil, nil
				time.Sleep(time.Minute)
				e.reconcile()
				e.assertMetric(pendingReleases, "0")
				e.assertMetric(releaseFailures, tc.count)
			})
		})
	}
}
