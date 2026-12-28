package kubernetes_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	rollingRepo      = "Example-Org/App"
	rollingExpiry    = "2100-01-01T00:00:00Z"
	rollingManagedBy = "renovate-server"
)

func (e *env) upgrade() *kubernetes.Runner {
	e.t.Helper()
	r, err := e.bound(testPlatform(), "1", true)
	if err != nil {
		e.t.Fatal(err)
	}
	e.runner = r
	e.queue = job.New(r, e.tokens, 1, e.metrics)
	return r
}

func (e *env) checkRollingLabels(labels map[string]string, want vcs.Binding) {
	e.t.Helper()
	if labels[instanceKey] != want.Instance || labels["renovate-server/principal"] != want.Principal || labels["app.kubernetes.io/managed-by"] != rollingManagedBy {
		e.t.Fatalf("unexpected provider labels: %v", labels)
	}
}

func (e *env) checkRollingRun(repo string, wantJob, wantToken vcs.Binding) batchv1.Job {
	e.t.Helper()
	jobs := e.jobs(repo)
	if len(jobs) != 1 || !active(&jobs[0]) {
		e.t.Fatalf("expected exactly one Job for %s, running", repo)
	}
	j := jobs[0]
	s, err := e.client.CoreV1().Secrets(namespace).Get(e.t.Context(), j.Name, metav1.GetOptions{})
	if err != nil {
		e.t.Fatal(err)
	}
	e.checkRollingLabels(j.Labels, wantJob)
	e.checkRollingLabels(j.Spec.Template.Labels, wantJob)
	e.checkRollingLabels(s.Labels, wantToken)
	if len(s.OwnerReferences) != 1 || s.OwnerReferences[0].UID != j.UID || s.OwnerReferences[0].Name != j.Name || string(s.Data["token"]) != "token-of-"+repo || s.Annotations["renovate-server/token-expires-by"] == "" {
		e.t.Fatalf("incorrect token Secret for %s", repo)
	}
	return j
}

// Both older releases ignore extra labels and write back the existing Secret.
func (e *env) rollback(j batchv1.Job) {
	e.t.Helper()
	ctx := e.t.Context()
	secrets := e.client.CoreV1().Secrets(namespace)
	s, err := secrets.Get(ctx, releaseName, metav1.GetOptions{})
	if err != nil {
		e.t.Fatal(err)
	}
	const key = "pending.json"
	if string(s.Data[key]) != `[{"value":"old","expires_by":"2100-01-01T00:00:00Z"},{"value":"new","expires_by":"2100-01-01T00:00:00Z"}]` {
		e.t.Fatal("legacy revocation encoding changed")
	}
	s.Data[key] = []byte(`[{"value":"new","expires_by":"2100-01-01T00:00:00Z"}]`)
	if _, err := secrets.Update(ctx, s, metav1.UpdateOptions{}); err != nil {
		e.t.Fatal(err)
	}
	data := []byte(fmt.Sprintf(`{"metadata":{"resourceVersion":%q,"annotations":{"renovate-server/rerun":"manual"}}}`, j.ResourceVersion))
	if _, err := e.client.BatchV1().Jobs(namespace).Patch(ctx, j.Name, types.MergePatchType, data, metav1.PatchOptions{}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) checkRollingReleases(want vcs.Binding) {
	e.t.Helper()
	s, err := e.client.CoreV1().Secrets(namespace).Get(e.t.Context(), releaseName, metav1.GetOptions{})
	if err != nil {
		e.t.Fatal(err)
	}
	e.checkRollingLabels(s.Labels, want)
	if s.Type != corev1.SecretTypeOpaque || len(s.OwnerReferences) != 0 || len(s.Data) != 1 {
		e.t.Fatal("unexpected revocation Secret format")
	}
}

func TestRollingUpgradeRollback(t *testing.T) {
	t.Parallel()
	for version, cursor := range map[string]bool{"v0.3.2": false, "397a45e": true} {
		t.Run(version, func(t *testing.T) { t.Parallel(); rollingUpgrade(t, cursor) })
	}
}

func rollingUpgrade(t *testing.T, withCursor bool) {
	t.Helper()
	e := newFenceEnv(t, 1)
	e.term(1)
	ctx := t.Context()
	old := vcs.Credential{Value: "old", ExpiresBy: rollingExpiry}
	fresh := vcs.Credential{Value: "new", ExpiresBy: rollingExpiry}
	e.enqueue(rollingRepo, queue.TriggerSchedule, queue.Queued)
	e.reconcile()
	first := e.checkRollingRun(rollingRepo, vcs.Binding{}, vcs.Binding{})
	if first.Name != "renovate-app-d57ebb97bf284a5c" || first.Labels["renovate-server/repository-hash"] != "43d2e89d95079f38" {
		t.Fatal("legacy queue identity changed")
	}
	if err := e.runner.UpdateReleases(ctx, []vcs.Credential{old}, nil); err != nil {
		t.Fatal(err)
	}
	e.checkRollingReleases(vcs.Binding{})
	legacy := e.queue
	leases := e.client.CoordinationV1().Leases(namespace)
	if !withCursor {
		if err := leases.Delete(ctx, cursorLease, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	r := e.upgrade()
	e.term(2)
	pending(t, r, old)
	e.enqueue("example-org/app", queue.TriggerSchedule, queue.AlreadyRunning)
	const current = "example-org/current"
	e.enqueue(current, queue.TriggerWebhook, queue.Queued)
	const late = "example-org/late"
	if got, err := legacy.Enqueue(ctx, late, queue.TriggerSchedule); err != nil || got != queue.Queued {
		t.Fatalf("legacy enqueue during rollout: %q, %v", got, err)
	}
	if err := r.UpdateReleases(ctx, []vcs.Credential{fresh}, nil); err != nil {
		t.Fatal(err)
	}
	if e.checkRollingRun(rollingRepo, vcs.Binding{}, vcs.Binding{}).UID != first.UID {
		t.Fatal("upgrade replaced the running Job")
	}
	e.finish(rollingRepo, batchv1.JobComplete)
	e.reconcile()
	binding := vcs.NewBinding(testPlatform(), "1", true)
	second := e.checkRollingRun(current, binding, binding)
	e.checkRollingReleases(binding)
	e.term(3)
	e.rollback(second)
	waiting := e.jobs(late)[0]
	cursor, err := leases.Get(ctx, cursorLease, metav1.GetOptions{})
	if err != nil || cursor.Spec.LeaseTransitions == nil || *cursor.Spec.LeaseTransitions != 2 {
		t.Fatal("upgrade did not establish term 2")
	}
	if withCursor {
		*cursor.Spec.LeaseTransitions = 3
		cursor.Annotations["renovate-server/pending-job"] = waiting.Name
		cursor.Annotations["renovate-server/pending-uid"] = string(waiting.UID)
		if _, err = leases.Update(ctx, cursor, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	r = e.upgrade()
	e.term(4)
	e.reconcile()
	stale := []byte(fmt.Sprintf(`{"metadata":{"resourceVersion":%q},"spec":{"suspend":false}}`, waiting.ResourceVersion))
	if _, err = e.client.BatchV1().Jobs(namespace).Patch(ctx, waiting.Name, types.MergePatchType, stale, metav1.PatchOptions{}); !apierrors.IsConflict(err) {
		t.Fatalf("late rollback start not fenced: %v", err)
	}
	pending(t, r, fresh)
	e.checkRollingReleases(binding)
	if e.checkRollingRun(current, binding, binding).UID != second.UID {
		t.Fatal("rollback replaced the running Job")
	}
	e.finish(current, batchv1.JobComplete)
	e.reconcile()
	if len(e.jobs(current)) != 2 || e.running(current) != 1 {
		t.Fatal("lost the rollback rerun")
	}
	e.finish(current, batchv1.JobComplete)
	e.reconcile()
	e.checkRollingRun(late, vcs.Binding{}, binding)
	e.finish(late, batchv1.JobComplete)
	e.reconcile()
	if !slices.Equal(e.tokens.revoked, []string{"token-of-" + rollingRepo, "token-of-" + current, "token-of-" + current, "token-of-" + late}) {
		t.Fatal("unexpected token releases across handoffs")
	}
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 4 {
		t.Fatalf("expected four runs after handoffs, got %d: %v", len(runs), err)
	}
	for _, run := range runs {
		if _, err := e.client.CoreV1().Secrets(namespace).Get(ctx, run.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) || !run.Settled {
			t.Fatalf("unfinished cleanup for %s: %v", run.Name, err)
		}
	}
	pending(t, r, fresh)
}
