package kubernetes_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const (
	retryRepo       = "example-org/limited"
	policyReason    = "PodFailurePolicy"
	notBeforeKey    = "renovate-server/not-before"
	retryEnabledKey = "renovate-server/retry-on-rate-limit"
)

func rateLimitTemplate() string {
	text := strings.Replace(manifest, "metadata:\n", "metadata:\n  annotations:\n    renovate-server/retry-on-rate-limit: 'true'\n", 1)
	return strings.Replace(text, "\nspec:\n", `
spec:
  podFailurePolicy:
    rules:
      - action: FailJob
        onExitCodes:
          containerName: renovate
          operator: In
          values: [75]
`, 1)
}

func (e *env) failWithReason(repo, reason string) {
	e.t.Helper()
	for _, j := range e.jobs(repo) {
		if !active(&j) {
			continue
		}
		j.Status.Conditions = []batchv1.JobCondition{{
			Type: batchv1.JobFailed, Status: corev1.ConditionTrue,
			Reason: reason, LastTransitionTime: metav1.Now(),
		}}
		if _, err := e.client.BatchV1().Jobs(namespace).UpdateStatus(e.t.Context(), &j, metav1.UpdateOptions{}); err != nil {
			e.t.Fatal(err)
		}
		return
	}
	e.t.Fatalf("%s has no running Job", repo)
}

func TestDelayedRetrySurvivesRestart(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.restart(rateLimitTemplate(), 1)
		e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
		e.reconcile()
		e.failWithReason(retryRepo, policyReason)
		e.reconcile()
		if len(e.jobs(retryRepo)) != 2 || e.running(retryRepo) != 0 || len(e.tokens.minted) != 1 {
			t.Fatal("expected one durable retry waiting without a token")
		}
		if got := testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("failure")); got != 1 {
			t.Fatalf("recorded failures = %v, want 1", got)
		}
		e.restart(rateLimitTemplate(), 1)
		time.Sleep(5*time.Minute - time.Second)
		e.reconcile()
		if e.running(retryRepo) != 0 || len(e.tokens.minted) != 1 {
			t.Fatal("retry started before the cooldown elapsed")
		}
		time.Sleep(time.Minute + time.Second)
		e.reconcile()
		e.reconcile()
		if e.running(retryRepo) != 1 || len(e.tokens.minted) != 2 {
			t.Fatal("expected exactly one retry after the cooldown")
		}
	})
}

func TestRetrySurvivesLostCreateResponse(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.restart(rateLimitTemplate(), 1)
	e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
	e.reconcile()
	e.failWithReason(retryRepo, policyReason)
	var created bool
	e.client.PrependReactor("create", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		req, ok := a.(clienttesting.CreateAction)
		if !ok || created {
			return false, nil, nil
		}
		j, ok := req.GetObject().(*batchv1.Job)
		if !ok || j.Annotations[notBeforeKey] == "" {
			return false, nil, nil
		}
		j.UID = "example-retry-uid"
		if err := e.client.Tracker().Create(a.GetResource(), j, namespace); err != nil {
			t.Fatal(err)
		}
		created = true
		return true, nil, io.ErrUnexpectedEOF
	})
	if err := e.queue.Reconcile(t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) || !created {
		t.Fatalf("expected to lose the response to retry creation, got %v", err)
	}
	e.restart(rateLimitTemplate(), 1)
	e.reconcile()
	if len(e.jobs(retryRepo)) != 2 || e.running(retryRepo) != 0 || len(e.tokens.minted) != 1 {
		t.Fatal("the ambiguous create duplicated or started the delayed retry")
	}
	if got := testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("failure")); got != 1 {
		t.Errorf("recorded failures = %v, want 1", got)
	}
}

func TestExplicitRerunTakesPrecedence(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.restart(rateLimitTemplate(), 1)
	e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
	e.reconcile()
	e.enqueue(retryRepo, queue.TriggerWebhook, queue.Rerun)
	e.failWithReason(retryRepo, policyReason)
	e.reconcile()
	if len(e.jobs(retryRepo)) != 2 || e.running(retryRepo) != 1 || len(e.tokens.minted) != 2 {
		t.Fatal("explicit rerun did not run right after the rate-limited run")
	}
}

func TestRetryWakesControllerWhenDue(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.restart(rateLimitTemplate(), 1)
		e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
		e.reconcile()
		e.failWithReason(retryRepo, policyReason)
		e.reconcile()
		due := e.retryTime(retryRepo)
		e.restart(rateLimitTemplate(), 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go e.queue.Run(ctx, func(err error) {
			if err != nil {
				t.Error(err)
			}
		})
		time.Sleep(time.Until(due) - time.Nanosecond)
		synctest.Wait()
		if e.running(retryRepo) != 0 {
			t.Error("retry started early")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if e.running(retryRepo) != 1 {
			t.Error("controller did not wake when the durable retry became eligible")
		}
	})
}

func (e *env) retryTime(repo string) time.Time {
	e.t.Helper()
	for _, j := range e.jobs(repo) {
		if *j.Spec.Suspend {
			due, err := time.Parse(time.RFC3339Nano, j.Annotations[notBeforeKey])
			if err != nil {
				e.t.Fatal(err)
			}
			return due
		}
	}
	e.t.Fatalf("%s has no waiting retry", repo)
	return time.Time{}
}

func TestNewRequestTakesRetrySlot(t *testing.T) {
	t.Parallel()
	for _, trigger := range []queue.Trigger{queue.TriggerManual, queue.TriggerWebhook} {
		t.Run(string(trigger), func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 1)
			e.restart(rateLimitTemplate(), 1)
			e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
			e.reconcile()
			e.failWithReason(retryRepo, policyReason)
			e.reconcile()
			e.restart(rateLimitTemplate(), 1)
			e.enqueue(retryRepo, trigger, queue.AlreadyQueued)
			e.reconcile()
			if len(e.jobs(retryRepo)) != 2 || e.running(retryRepo) != 1 || len(e.tokens.minted) != 2 {
				t.Fatal("new request did not take the waiting retry's slot immediately")
			}
			for _, j := range e.jobs(retryRepo) {
				if active(&j) && j.Annotations[notBeforeKey] != "" {
					t.Error("promoted retry still has a cooldown annotation")
				}
			}
			e.failWithReason(retryRepo, policyReason)
			e.reconcile()
			if wait := time.Until(e.retryTime(retryRepo)); wait < 4*time.Minute || wait >= 6*time.Minute {
				t.Errorf("new request did not reset the retry budget: delay %s", wait)
			}
		})
	}
}

func TestRetryBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.restart(rateLimitTemplate(), 1)
		e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
		e.reconcile()
		for _, minDelay := range []time.Duration{5 * time.Minute, 10 * time.Minute} {
			e.failWithReason(retryRepo, policyReason)
			e.reconcile()
			delay := time.Until(e.retryTime(retryRepo))
			if delay < minDelay || delay >= minDelay+time.Minute {
				t.Fatalf("delay = %s, want [%s, %s)", delay, minDelay, minDelay+time.Minute)
			}
			time.Sleep(delay)
			e.reconcile()
		}
		e.failWithReason(retryRepo, policyReason)
		e.reconcile()
		if len(e.jobs(retryRepo)) != 3 || e.running(retryRepo) != 0 || len(e.tokens.minted) != 3 {
			t.Error("retry budget was not exhausted after three failed attempts")
		}
		if got := testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("failure")); got != 3 {
			t.Errorf("recorded failures = %v, want 3", got)
		}
	})
}

func TestRateLimitRetriesAreStaggered(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 2)
		e.restart(rateLimitTemplate(), 2)
		const second = "example-org/other"
		for _, repo := range []string{retryRepo, second} {
			e.enqueue(repo, queue.TriggerManual, queue.Queued)
		}
		e.reconcile()
		for _, repo := range []string{retryRepo, second} {
			e.failWithReason(repo, policyReason)
		}
		e.reconcile()
		if e.retryTime(retryRepo).Truncate(time.Second).Equal(e.retryTime(second).Truncate(time.Second)) {
			t.Error("simultaneous rate limits produced retries in the same second")
		}
	})
}

func TestOtherFailuresDoNotRetry(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ template, reason string }{
		"backoff":                {rateLimitTemplate(), "BackoffLimitExceeded"},
		"deadline":               {rateLimitTemplate(), "DeadlineExceeded"},
		"no opt in":              {strings.Replace(rateLimitTemplate(), retryEnabledKey+": 'true'", retryEnabledKey+": 'false'", 1), policyReason},
		"missing policy":         {strings.Replace(manifest, "metadata:\n", "metadata:\n  annotations:\n    "+retryEnabledKey+": 'true'\n", 1), policyReason},
		"wrong code":             {strings.Replace(rateLimitTemplate(), "[75]", "[4]", 1), policyReason},
		"other container":        {strings.Replace(rateLimitTemplate(), "containerName: renovate", "containerName: sidecar", 1), policyReason},
		"negated operator":       {strings.Replace(rateLimitTemplate(), "operator: In", "operator: NotIn", 1), policyReason},
		"multiple codes":         {strings.Replace(rateLimitTemplate(), "[75]", "[4, 75]", 1), policyReason},
		"multiple failjob rules": {strings.Replace(rateLimitTemplate(), "      - action: FailJob", "      - action: FailJob\n        onPodConditions: [{type: DisruptionTarget}]\n      - action: FailJob", 1), policyReason},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 1)
			e.restart(tc.template, 1)
			e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
			e.reconcile()
			e.failWithReason(retryRepo, tc.reason)
			e.reconcile()
			if len(e.jobs(retryRepo)) != 1 || len(e.tokens.minted) != 1 {
				t.Error("an unrelated failure was retried")
			}
			if got := testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("failure")); got != 1 {
				t.Errorf("recorded failures = %v, want 1", got)
			}
		})
	}
}
func TestRetryCooldownDoesNotCountAsQueueWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.restart(rateLimitTemplate(), 1)
		e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
		e.reconcile()
		e.failWithReason(retryRepo, policyReason)
		e.reconcile()
		due := e.retryTime(retryRepo)
		e.restart(rateLimitTemplate(), 1)
		e.reconcile()
		if got := testutil.ToFloat64(e.metrics.Queued); got != 0 {
			t.Errorf("queue reports %v during cooldown, want zero", got)
		}
		const wait = 13 * time.Second
		time.Sleep(time.Until(due) + wait)
		e.reconcile()
		e.assertSingleQueueWait(wait)
	})
}

func TestProviderRejectsRetryAfterRepositoryBecomesInvalid(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.restart(rateLimitTemplate(), 1)
	e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
	e.reconcile()
	e.failWithReason(retryRepo, policyReason)
	e.queue = job.NewWithValidation(e.runner, e.tokens, 1, e.metrics, func(string) bool { return false })
	e.reconcile()
	if jobs := e.jobs(retryRepo); len(jobs) != 1 || *jobs[0].Spec.Suspend {
		t.Fatalf("invalid repository retained a retry: %d Jobs", len(jobs))
	}
	if got := testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("failure")); got != 1 {
		t.Errorf("failures = %v, want 1", got)
	}
}
func TestRetryStartIsFencedAcrossLeaderHandover(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newFenceEnv(t, 1)
		e.restart(rateLimitTemplate(), 1)
		e.term(1)
		e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
		e.reconcile()
		e.failWithReason(retryRepo, policyReason)
		e.reconcile()
		due := e.retryTime(retryRepo)
		time.Sleep(time.Until(due))
		var delayed clienttesting.PatchAction
		e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
			if delayed == nil {
				delayed, _ = a.(clienttesting.PatchAction)
				return true, nil, io.ErrUnexpectedEOF
			}
			return false, nil, nil
		})
		if err := e.queue.Reconcile(t.Context()); !errors.Is(err, job.ErrStartUnknown) || delayed == nil {
			t.Fatalf("expected ambiguous retry start: %v", err)
		}
		name := delayed.GetName()
		api := e.client.BatchV1().Jobs(namespace)
		before, err := api.Get(t.Context(), name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		leases := e.client.CoordinationV1().Leases(namespace)
		cursor, err := leases.Get(t.Context(), "renovate-server-start", metav1.GetOptions{})
		if err != nil || cursor.Annotations["renovate-server/pending-job"] != name || cursor.Annotations["renovate-server/pending-uid"] != string(before.UID) {
			t.Fatalf("ambiguous start wasn't recorded in the cursor: %v", err)
		}
		const nextRepo = "example-org/urgent"
		e.enqueue(nextRepo, queue.TriggerWebhook, queue.Queued)
		e.restart(rateLimitTemplate(), 1)
		e.termFor(2, "example-leader-two")
		e.reconcile()
		_, err = api.Patch(t.Context(), name, delayed.GetPatchType(), delayed.GetPatch(), metav1.PatchOptions{})
		if !apierrors.IsConflict(err) || e.running(retryRepo) != 0 || e.running(nextRepo) != 1 {
			t.Fatalf("late retry start was not fenced under the new leader: %v", err)
		}
		e.finish(nextRepo, batchv1.JobComplete)
		e.reconcile()
		after, err := api.Get(t.Context(), name, metav1.GetOptions{})
		if err != nil || after.UID != before.UID || after.Annotations[notBeforeKey] != due.Format(time.RFC3339Nano) || e.running(retryRepo) != 1 || len(e.jobs(retryRepo)) != 2 {
			t.Fatalf("new leader did not start the original retry exactly once: %v", err)
		}
	})
}
func TestPromotedRetryWaitStartsAtTheNewRequest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.restart(rateLimitTemplate(), 1)
		e.enqueue(retryRepo, queue.TriggerManual, queue.Queued)
		e.reconcile()
		e.failWithReason(retryRepo, policyReason)
		e.reconcile()
		e.restart(rateLimitTemplate(), 1)
		time.Sleep(time.Minute)
		e.enqueue(retryRepo, queue.TriggerWebhook, queue.AlreadyQueued)
		const wait = 3 * time.Second
		time.Sleep(wait)
		e.reconcile()
		e.assertSingleQueueWait(wait)
	})
}

func (e *env) assertSingleQueueWait(wait time.Duration) {
	e.t.Helper()
	families, err := e.registry.Gather()
	if err != nil {
		e.t.Fatal(err)
	}
	for _, family := range families {
		if strings.HasSuffix(family.GetName(), "_queue_wait_duration_seconds") {
			h := family.GetMetric()[0].GetHistogram()
			if h.GetSampleCount() != 1 || h.GetSampleSum() != wait.Seconds() {
				e.t.Errorf("queue histogram count=%d sum=%g, want one %s wait after eligibility", h.GetSampleCount(), h.GetSampleSum(), wait)
			}
			return
		}
	}
	e.t.Fatal("queue wait histogram missing")
}
