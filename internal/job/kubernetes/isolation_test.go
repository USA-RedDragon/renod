package kubernetes_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	damagedRepo  = "example-org/damaged"
	principalKey = "renovate-server/principal"
)

func boundEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t, 1)
	r, err := e.bound(testPlatform(), "1", false)
	if err != nil {
		t.Fatal(err)
	}
	e.runner = r
	e.queue = job.New(r, e.tokens, 1, e.metrics)
	e.enqueue(damagedRepo, queue.TriggerSchedule, queue.Queued)
	return e
}

func (e *env) damage(change func(*batchv1.Job)) string {
	e.t.Helper()
	j := e.jobs(damagedRepo)[0]
	change(&j)
	if _, err := e.client.BatchV1().Jobs(namespace).Update(e.t.Context(), &j, metav1.UpdateOptions{}); err != nil {
		e.t.Fatal(err)
	}
	return j.Name
}

func TestDamagedActiveJob(t *testing.T) {
	t.Parallel()
	const next = "example-org/next"
	e := boundEnv(t)
	e.reconcile()
	name := e.damage(func(j *batchv1.Job) { j.Spec.Template.Spec.Containers = nil })
	e.enqueue(next, queue.TriggerManual, queue.Queued)
	e.client.ClearActions()
	e.reconcile()
	if e.running(next) != 0 || len(e.tokens.minted) != 1 {
		t.Fatal("damaged active job did not reserve a slot")
	}
	e.finish(damagedRepo, batchv1.JobComplete)
	e.reconcile()
	if e.running(next) != 1 || len(e.tokens.revoked) != 0 {
		t.Fatal("damaged completion must free its slot without releasing its token")
	}
	for _, a := range e.client.Actions() {
		if named, ok := a.(interface{ GetName() string }); ok && named.GetName() == name && a.GetResource().Resource == "secrets" {
			t.Errorf("unexpected %s of damaged job's token", a.GetVerb())
		}
	}
}

func TestEnqueuePastDamagedJob(t *testing.T) {
	t.Parallel()
	e := boundEnv(t)
	name := e.damage(func(j *batchv1.Job) { delete(j.Annotations, repoAnnotation) })
	e.enqueue(damagedRepo, queue.TriggerManual, queue.Queued)
	e.enqueue(damagedRepo, queue.TriggerWebhook, queue.AlreadyQueued)
	e.reconcile()
	if e.running(damagedRepo) != 1 || !slices.Equal(e.tokens.minted, []string{damagedRepo}) {
		t.Fatal("expected one healthy successor")
	}
	j, err := e.client.BatchV1().Jobs(namespace).Get(t.Context(), name, metav1.GetOptions{})
	if err != nil || !*j.Spec.Suspend {
		t.Fatalf("damaged job did not remain suspended: %v", err)
	}
}

func TestDamagedJobIsolation(t *testing.T) {
	t.Parallel()
	const good = "example-org/healthy"
	e := boundEnv(t)
	e.damage(func(j *batchv1.Job) { delete(j.Annotations, repoAnnotation) })
	e.enqueue(good, queue.TriggerManual, queue.Queued)
	e.reconcile()
	if !slices.Equal(e.tokens.minted, []string{good}) || e.running(good) != 1 {
		t.Fatal("only the healthy job should start")
	}
}

func TestMalformedJobDoesNotOwnQueue(t *testing.T) {
	t.Parallel()
	for field, change := range map[string]func(*batchv1.Job){
		"missing identity and template": func(j *batchv1.Job) {
			j.Spec.Template = corev1.PodTemplateSpec{}
			j.Labels = map[string]string{"app.kubernetes.io/managed-by": rollingManagedBy}
		},
		"missing principal": func(j *batchv1.Job) { delete(j.Labels, principalKey) },
		"only template identity": func(j *batchv1.Job) {
			delete(j.Labels, instanceKey)
			delete(j.Labels, principalKey)
		},
		"duplicate repositories": func(j *batchv1.Job) {
			c := &j.Spec.Template.Spec.Containers[0]
			c.Env = append(c.Env, corev1.EnvVar{Name: "RENOVATE_REPOSITORIES", Value: "example-org/other"})
		},
		"token reference": func(j *batchv1.Job) {
			for _, v := range j.Spec.Template.Spec.Containers[0].Env {
				if v.Name == "RENOVATE_TOKEN" {
					v.ValueFrom.SecretKeyRef.Name = "wrong-secret"
				}
			}
		},
	} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			e := boundEnv(t)
			e.damage(change)
			runs, err := e.runner.List(t.Context())
			if err != nil || len(runs) != 0 {
				t.Fatalf("got %d runs, %v; expected isolated damage", len(runs), err)
			}
		})
	}
}

func TestForeignJobWithDamage(t *testing.T) {
	t.Parallel()
	for field, change := range map[string]func(*batchv1.Job){
		"instance":  func(j *batchv1.Job) { j.Labels[instanceKey] = "different-instance" },
		"principal": func(j *batchv1.Job) { j.Labels[principalKey] = "2" },
		"platform": func(j *batchv1.Job) {
			c := &j.Spec.Template.Spec.Containers[0]
			c.Env = append(c.Env, corev1.EnvVar{Name: "RENOVATE_PLATFORM", Value: "different-provider"})
		},
		"endpoint": func(j *batchv1.Job) {
			c := &j.Spec.Template.Spec.Containers[0]
			c.Env = append(c.Env, corev1.EnvVar{Name: "RENOVATE_ENDPOINT", Value: "https://other.example.com"})
		},
	} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			e := boundEnv(t)
			e.enqueue("example-org/ready", queue.TriggerManual, queue.Queued)
			name := e.damage(func(j *batchv1.Job) {
				delete(j.Annotations, repoAnnotation)
				change(j)
			})
			err := e.queue.Reconcile(t.Context())
			if !errors.Is(err, kubernetes.ErrForeign) || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "renovate-server-provider") || len(e.tokens.minted) != 0 {
				t.Fatalf("expected foreign queue error naming the Job and binding, got %v", err)
			}
		})
	}
}

func TestDamagedRunBlocksSuccessor(t *testing.T) {
	t.Parallel()
	for field, change := range map[string]func(*batchv1.Job){
		"env":        func(j *batchv1.Job) { j.Spec.Template.Spec.Containers[0].Env = nil },
		"annotation": func(j *batchv1.Job) { delete(j.Annotations, repoAnnotation) },
	} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			e := boundEnv(t)
			e.queue = job.New(e.runner, e.tokens, 2, e.metrics)
			e.reconcile()
			name := e.damage(change)
			e.enqueue(damagedRepo, queue.TriggerManual, queue.Queued)
			e.reconcile()
			if len(e.tokens.minted) != 1 {
				t.Fatal("successor started beside damaged run")
			}
			jobs := e.client.BatchV1().Jobs(namespace)
			j, err := jobs.Get(t.Context(), name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			j.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
			if _, err = jobs.UpdateStatus(t.Context(), j, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			e.reconcile()
			if e.running(damagedRepo) != 1 || len(e.tokens.minted) != 2 || len(e.tokens.revoked) != 0 {
				t.Fatal("successor did not start cleanly after damaged run ended")
			}
		})
	}
}

func TestMalformedJobMetrics(t *testing.T) {
	t.Parallel()
	const failedJob, cleanupState = "failed", "cleanup-pending"
	for _, state := range []string{"complete", failedJob, cleanupState} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			e := boundEnv(t)
			e.reconcile()
			e.damage(func(j *batchv1.Job) {
				delete(j.Labels, principalKey)
				start := metav1.NewTime(time.Now().Add(-time.Minute))
				j.Status.StartTime = &start
				condition := batchv1.JobComplete
				if state == failedJob {
					condition = batchv1.JobFailed
				}
				j.Status.Conditions = []batchv1.JobCondition{{Type: condition, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}}
				if state == cleanupState {
					j.Annotations["renovate-server/settled"] = state
					e.tokens.revokeErr = errors.New("must not release")
				}
			})
			e.reconcile()
			e.assertMetric(`renovate_server_runs_finished_total{result="success"}`, "0")
			e.assertMetric(`renovate_server_runs_finished_total{result="failure"}`, "0")
			e.assertMetric(runSeconds+"_count", "0")
			e.assertMetric(pendingReleases, "0")
			e.assertMetric(releaseFailures, "0")
		})
	}
}
