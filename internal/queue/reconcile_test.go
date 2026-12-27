package queue_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/github"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (e *env) reconcile() {
	e.t.Helper()
	if err := e.queue.Reconcile(e.t.Context()); err != nil {
		e.t.Fatal(err)
	}
}

func active(job *batchv1.Job) bool {
	return !*job.Spec.Suspend && len(job.Status.Conditions) == 0
}

func (e *env) running(repo string) int {
	e.t.Helper()
	count := 0
	for _, job := range e.jobs(repo) {
		if active(&job) {
			count++
		}
	}
	return count
}

func (e *env) finish(repo string, condition batchv1.JobConditionType) string {
	e.t.Helper()
	for _, job := range e.jobs(repo) {
		if !active(&job) {
			continue
		}
		job.Status.Conditions = []batchv1.JobCondition{{Type: condition, Status: corev1.ConditionTrue}}
		if _, err := e.client.BatchV1().Jobs(namespace).UpdateStatus(e.t.Context(), &job, metav1.UpdateOptions{}); err != nil {
			e.t.Fatal(err)
		}
		return job.Name
	}
	e.t.Fatalf("%s has no running Job", repo)
	return ""
}

func TestRunLifecycle(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	const repo = "Example-Org/My.App"
	e.enqueue(repo, queue.TriggerSchedule, queue.Queued)

	job := e.jobs(repo)[0]
	if !*job.Spec.Suspend || e.running(repo) != 0 {
		t.Fatal("a new Job must be suspended")
	}
	if !strings.HasPrefix(job.Name, "renovate-my-app-") || job.Labels["team"] != "example" {
		t.Errorf("name %q, labels %v", job.Name, job.Labels)
	}
	if *job.Spec.BackoffLimit != 0 || *job.Spec.ActiveDeadlineSeconds != 3600 || job.Spec.TTLSecondsAfterFinished == nil {
		t.Errorf("limits not set: %+v", job.Spec)
	}
	vars := map[string]corev1.EnvVar{}
	for _, v := range job.Spec.Template.Spec.Containers[0].Env {
		if _, ok := vars[v.Name]; ok {
			t.Errorf("%s is set twice", v.Name)
		}
		vars[v.Name] = v
	}
	if vars["LOG_LEVEL"].Value != "debug" || vars["RENOVATE_REPOSITORIES"].Value != repo {
		t.Errorf("env = %v", vars)
	}
	if ref := vars["RENOVATE_TOKEN"].ValueFrom; ref == nil || ref.SecretKeyRef.Name != job.Name {
		t.Errorf("RENOVATE_TOKEN = %+v", vars["RENOVATE_TOKEN"])
	}
	if len(e.tokens.minted) != 0 {
		t.Error("a token was created before the Job started")
	}

	e.reconcile()
	if e.running(repo) != 1 {
		t.Fatal("the Job did not start")
	}
	secret, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), job.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if string(secret.Data["token"]) != "token-of-"+repo || len(secret.OwnerReferences) != 1 || secret.OwnerReferences[0].UID != job.UID || job.UID == "" {
		t.Error("wrong token or Job owner")
	}

	e.finish(repo, batchv1.JobFailed)
	e.reconcile()
	e.reconcile()
	if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), job.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Errorf("the token is still there: %v", err)
	}
	if got := testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("failure")); got != 1 {
		t.Errorf("counted %v failures, want 1", got)
	}
	if got := len(e.jobs(repo)); got != 1 {
		t.Errorf("%d Jobs, want only the finished one", got)
	}
	e.enqueue(repo, queue.TriggerSchedule, queue.Queued)
}

func TestDedupeAndRerun(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 2)
	const repo = "example-org/app"
	e.enqueue(repo, queue.TriggerSchedule, queue.Queued)
	e.enqueue(repo, queue.TriggerSchedule, queue.AlreadyQueued)
	e.reconcile()
	e.enqueue(repo, queue.TriggerSchedule, queue.AlreadyRunning)
	e.enqueue(repo, queue.TriggerWebhook, queue.Rerun)
	e.enqueue(repo, queue.TriggerSchedule, queue.AlreadyRunning)
	e.reconcile()
	if len(e.jobs(repo)) != 1 {
		t.Fatal("the rerun was queued before the run finished")
	}
	first := e.finish(repo, batchv1.JobComplete)
	e.reconcile()
	if len(e.jobs(repo)) != 2 || e.running(repo) != 1 {
		t.Fatalf("the rerun did not start: %d Jobs", len(e.jobs(repo)))
	}
	for _, job := range e.jobs(repo) {
		if job.Name != first && job.Annotations["renovate-server/trigger"] != "webhook" {
			t.Errorf("the rerun lost its trigger: %v", job.Annotations)
		}
	}
	e.finish(repo, batchv1.JobComplete)
	e.reconcile()
	if len(e.jobs(repo)) != 2 {
		t.Error("a rerun was queued twice")
	}
}

func TestConcurrencyAndOrder(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 2)
	for _, repo := range []string{"example-org/a", "example-org/b", "example-org/c", "example-org/d"} {
		e.enqueue(repo, queue.TriggerSchedule, queue.Queued)
	}
	e.enqueue("example-org/d", queue.TriggerWebhook, queue.AlreadyQueued)
	e.enqueue("example-org/e", queue.TriggerManual, queue.Queued)
	e.reconcile()
	e.reconcile()
	if got := strings.Join(e.tokens.minted, " "); got != "example-org/d example-org/e" {
		t.Errorf("started %q, want the urgent runs", got)
	}
	if got := testutil.ToFloat64(e.metrics.Queued); got != 3 {
		t.Errorf("queue depth %v, want 3", got)
	}
	e.finish("example-org/d", batchv1.JobComplete)
	e.reconcile()
	if e.running("example-org/a") != 1 || e.running("example-org/b") != 0 {
		t.Error("the oldest scheduled run did not start next")
	}
}

func TestStartFailures(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	broken := errors.New("broken")
	e.tokens.errs["example-org/broken"] = broken
	e.tokens.errs["example-org/gone"] = fmt.Errorf("wrapped: %w", github.ErrNotInstalled)
	e.enqueue("example-org/broken", queue.TriggerSchedule, queue.Queued)
	e.enqueue("example-org/gone", queue.TriggerSchedule, queue.Queued)
	e.enqueue("example-org/app", queue.TriggerSchedule, queue.Queued)
	if err := e.queue.Reconcile(t.Context()); !errors.Is(err, broken) {
		t.Errorf("got %v, want the token error", err)
	}
	if e.running("example-org/app") != 1 {
		t.Error("a failing repository blocked the queue")
	}
	if len(e.jobs("example-org/gone")) != 0 {
		t.Error("the Job of a repository without the App was kept")
	}
	if len(e.jobs("example-org/broken")) != 1 {
		t.Error("the Job was dropped after a temporary error")
	}
	e.finish("example-org/app", batchv1.JobComplete)
	e.reconcile()
	if got := strings.Count(strings.Join(e.tokens.minted, " "), "broken"); got != 1 {
		t.Errorf("tried %d times without waiting", got)
	}
}
