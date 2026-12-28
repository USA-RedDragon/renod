package kubernetes_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const cursorLease = "renovate-server-start"

func boundFence(t *testing.T) *env {
	t.Helper()
	e := newFenceEnv(t, 1)
	r, err := e.bound(testPlatform(), "1", false)
	if err != nil {
		t.Fatal(err)
	}
	e.runner = r
	e.queue = job.New(r, e.tokens, 1, e.metrics)
	e.term(1)
	e.enqueue(damagedRepo, queue.TriggerSchedule, queue.Queued)
	return e
}

func TestDamagedFence(t *testing.T) {
	t.Parallel()
	for name, term := range map[string]int32{"pending": 2, "legacy": 3} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := boundFence(t)
			ctx := t.Context()
			runs, err := e.runner.List(ctx)
			if err != nil || len(runs) != 1 {
				t.Fatal(err)
			}
			leases := e.client.CoordinationV1().Leases(namespace)
			cursor, err := leases.Get(ctx, cursorLease, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			cursor.Annotations["renovate-server/pending-job"] = runs[0].Name
			cursor.Annotations["renovate-server/pending-uid"] = runs[0].ID
			if _, err = leases.Update(ctx, cursor, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			damaged := e.damage(func(j *batchv1.Job) { j.Spec.Template.Spec.Containers = nil })
			e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
				if action, ok := a.(clienttesting.PatchAction); ok && action.GetName() == damaged {
					return true, nil, errors.New("cannot patch malformed job")
				}
				return false, nil, nil
			})
			e.enqueue(rollingRepo, queue.TriggerManual, queue.Queued)
			e.term(term)
			e.reconcile()
			if e.running(rollingRepo) != 1 || e.running(damagedRepo) != 0 || len(e.tokens.minted) != 1 {
				t.Fatal("damaged waiting job interfered with dispatch")
			}
		})
	}
}

func TestDamagedHandover(t *testing.T) {
	t.Parallel()
	e := boundFence(t)
	e.reconcile()
	e.damage(func(j *batchv1.Job) { j.Spec.Template.Spec.Containers = nil })
	e.enqueue(rollingRepo, queue.TriggerManual, queue.Queued)
	e.term(2)
	e.reconcile()
	e.term(4)
	e.reconcile()
	if e.running(rollingRepo) != 0 || e.running(damagedRepo) != 1 || len(e.tokens.minted) != 1 {
		t.Fatal("lost occupied slot")
	}
	e.finish(damagedRepo, batchv1.JobComplete)
	e.reconcile()
	if e.running(rollingRepo) != 1 || len(e.tokens.revoked) != 0 {
		t.Fatal("damaged job cleanup or slot leak")
	}
}

func TestRejectedBoundStart(t *testing.T) {
	t.Parallel()
	const foreignJob = "different principal"
	const activeJob = "already running"
	for _, scenario := range []string{foreignJob, "malformed", activeJob} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			e := boundFence(t)
			ctx := t.Context()
			runs, err := e.runner.List(ctx)
			if err != nil || len(runs) != 1 {
				t.Fatal(err)
			}
			run := runs[0]
			e.damage(func(j *batchv1.Job) {
				if scenario == foreignJob {
					j.Labels[principalKey] = "2"
				} else {
					delete(j.Labels, principalKey)
				}
				if scenario == activeJob {
					*j.Spec.Suspend = false
				}
			})
			cred, err := e.tokens.Acquire(ctx, damagedRepo)
			if err != nil {
				t.Fatal(err)
			}
			e.tokens.revokeErr = errors.New("revocation unavailable")
			_, started, err := e.runner.Start(ctx, run, cred)
			if started || err == nil {
				t.Fatal("accepted changed job")
			}
			cursor, readErr := e.client.CoordinationV1().Leases(namespace).Get(ctx, cursorLease, metav1.GetOptions{})
			if readErr != nil || cursor.Annotations["renovate-server/pending-job"] != run.Name {
				t.Fatal("start did not advance the cursor")
			}
			_, secretErr := e.client.CoreV1().Secrets(namespace).Get(ctx, run.Name, metav1.GetOptions{})
			if scenario == activeJob {
				if !errors.Is(err, job.ErrStartUnknown) || secretErr != nil || len(e.tokens.revoked) != 0 {
					t.Fatal("removed a possibly live credential")
				}
				return
			}
			if errors.Is(err, kubernetes.ErrForeign) != (scenario == foreignJob) || !slices.Equal(e.tokens.revoked, []string{cred.Value}) || !apierrors.IsNotFound(secretErr) {
				t.Fatalf("expected safe refusal, got %v, releases %d, secret %v", err, len(e.tokens.revoked), secretErr)
			}
			if scenario == foreignJob {
				if err = e.queue.Reconcile(ctx); !errors.Is(err, kubernetes.ErrForeign) {
					t.Fatal("foreign job did not block queue")
				}
				e.damage(func(j *batchv1.Job) { delete(j.Labels, principalKey) })
			}
			e.enqueue(rollingRepo, queue.TriggerManual, queue.Queued)
			e.term(2)
			e.reconcile()
			if e.running(rollingRepo) != 1 || e.running(damagedRepo) != 0 {
				t.Fatal("rejected start held slot")
			}
		})
	}
}

func TestBindingBeforeCursor(t *testing.T) {
	t.Parallel()
	e := newFenceEnv(t, 1)
	e.enqueue(rollingRepo, queue.TriggerManual, queue.Queued)
	e.client.ClearActions()
	p := testPlatform()
	if _, err := e.bound(p, "1", false); !errors.Is(err, kubernetes.ErrForeign) {
		t.Fatal("adopted foreign work")
	}
	if _, err := e.bound(p, "1", true); err != nil {
		t.Fatal(err)
	}
	for _, a := range e.client.Actions() {
		if a.GetResource().Resource == "leases" || a.GetVerb() == "patch" || a.GetVerb() == "delete" {
			t.Fatalf("side effect while binding: %s %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
}

func TestDelayedStartWithDamagedSlot(t *testing.T) {
	t.Parallel()
	e := boundFence(t)
	e.reconcile()
	e.damage(func(j *batchv1.Job) { j.Spec.Template.Spec.Containers = nil })
	e.queue = job.New(e.runner, e.tokens, 2, e.metrics)
	e.enqueue(rollingRepo, queue.TriggerSchedule, queue.Queued)
	var delayed clienttesting.PatchAction
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if delayed == nil {
			delayed, _ = a.(clienttesting.PatchAction)
			return true, nil, errors.New("lost response")
		}
		return false, nil, nil
	})
	if err := e.queue.Reconcile(t.Context()); !errors.Is(err, job.ErrStartUnknown) || delayed == nil {
		t.Fatalf("expected ambiguous start: %v", err)
	}
	e.enqueue(metricRepo, queue.TriggerManual, queue.Queued)
	next, err := e.bound(testPlatform(), "1", false)
	if err != nil {
		t.Fatal(err)
	}
	e.runner = next
	e.queue = job.New(next, e.tokens, 2, e.metrics)
	e.term(2)
	e.reconcile()
	_, err = e.client.BatchV1().Jobs(namespace).Patch(t.Context(), delayed.GetName(), delayed.GetPatchType(), delayed.GetPatch(), metav1.PatchOptions{})
	if !apierrors.IsConflict(err) || e.running(damagedRepo) != 1 || e.running(rollingRepo) != 0 || e.running(metricRepo) != 1 {
		t.Fatalf("late start exceeded two slots or blocked healthy work: %v", err)
	}
}
