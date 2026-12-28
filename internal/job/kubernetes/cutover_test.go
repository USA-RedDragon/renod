package kubernetes_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renod/internal/job/kubernetes/leader"
	"github.com/USA-RedDragon/renod/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const previousController = "renovate-server"

func TestElectionIgnoresPreviousLease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		leases := e.client.CoordinationV1().Leases(namespace)
		old := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: previousController, Namespace: namespace},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: new("previous-replica"), LeaseDurationSeconds: new(int32(60)), RenewTime: new(metav1.NewMicroTime(time.Now()))}}
		stored, err := leases.Create(t.Context(), old, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go leader.Run(ctx, e.client.CoordinationV1(), namespace, "new-replica", e.metrics, func(ctx context.Context) { <-ctx.Done() })
		synctest.Wait()
		if testutil.ToFloat64(e.metrics.Leader) != 1 {
			t.Fatal("old Lease blocked renod leader election")
		}
		if result, err := leases.Get(ctx, "renod", metav1.GetOptions{}); err != nil || result.Spec.HolderIdentity == nil || *result.Spec.HolderIdentity != "new-replica" {
			t.Fatalf("missing independent election Lease: %v", err)
		}
		if got, err := leases.Get(ctx, previousController, metav1.GetOptions{}); err != nil || !equality.Semantic.DeepEqual(stored, got) {
			t.Fatalf("old election Lease changed: %v", err)
		}
	})
}

func TestWarmAlongsidePreviousInstallation(t *testing.T) {
	t.Parallel()
	const managed = "app.kubernetes.io/managed-by"
	ctx := t.Context()
	e := newEnv(t, 1)
	jobs := e.client.BatchV1().Jobs(namespace)
	secrets := e.client.CoreV1().Secrets(namespace)
	leases := e.client.CoordinationV1().Leases(namespace)
	objects := []runtime.Object{}
	for _, phase := range []string{"waiting", "running", "finished"} {
		name := "renovate-example-" + phase
		j := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace, UID: types.UID("old-" + phase), ResourceVersion: "1",
			Labels: map[string]string{managed: previousController},
			Annotations: map[string]string{
				previousController + "/repository": "example-org/" + phase,
				previousController + "/rerun":      "webhook",
			},
		}, Spec: batchv1.JobSpec{Suspend: new(phase == "waiting")}}
		if phase == "finished" {
			j.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobComplete, Status: corev1.ConditionTrue}}
		}
		objects = append(objects, j, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: map[string]string{managed: previousController},
				OwnerReferences: []metav1.OwnerReference{{Kind: "Job", APIVersion: "batch/v1", Name: name, UID: j.UID}}},
			Data: map[string][]byte{"token": []byte("synthetic-old-token")},
		})
	}
	objects = append(objects,
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: previousController + "-revocations", Namespace: namespace, Labels: map[string]string{managed: previousController}},
			Type: corev1.SecretTypeOpaque, Data: map[string][]byte{"pending.json": []byte(`[{"value":"synthetic-unused-token","expires_by":"2100-01-01T00:00:00Z"}]`)}},
		&coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: previousController, Namespace: namespace, UID: "old-election"},
			Spec: coordinationv1.LeaseSpec{HolderIdentity: new("previous-replica"), LeaseTransitions: new(int32(1))}},
	)
	for _, object := range objects {
		if err := e.client.Tracker().Add(object.DeepCopyObject()); err != nil {
			t.Fatal(err)
		}
	}
	r := e.upgrade()
	e.term(1)
	e.reconcile()
	runs, err := r.List(ctx)
	if err != nil || len(runs) != 0 {
		t.Fatalf("renod saw %d old runs, error %v", len(runs), err)
	}
	pending, err := r.PendingReleases(ctx)
	if err != nil || len(pending) != 0 {
		t.Fatalf("renod saw %d old pending releases, error %v", len(pending), err)
	}
	if len(e.tokens.minted) != 0 || len(e.tokens.revoked) != 0 {
		t.Fatal("warming renod minted or revoked tokens")
	}
	e.assertMetric("renod_jobs_queued", "0")
	e.assertMetric("renod_jobs_running", "0")
	for _, object := range objects {
		var readback runtime.Object
		var err error
		switch old := object.(type) {
		case *batchv1.Job:
			readback, err = jobs.Get(ctx, old.Name, metav1.GetOptions{})
		case *corev1.Secret:
			readback, err = secrets.Get(ctx, old.Name, metav1.GetOptions{})
		case *coordinationv1.Lease:
			readback, err = leases.Get(ctx, old.Name, metav1.GetOptions{})
		}
		if err != nil || !equality.Semantic.DeepEqual(object, readback) {
			t.Fatalf("old object changed (%T): %v", object, err)
		}
	}
}

func TestSameNameJobConflictUntilDrain(t *testing.T) {
	t.Parallel()
	const repo, name = "example-org/app", "renovate-app-d57ebb97bf284a5c"
	ctx := t.Context()
	e := newEnv(t, 1)
	jobs := e.client.BatchV1().Jobs(namespace)
	old := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace,
		Labels:      map[string]string{"app.kubernetes.io/managed-by": previousController},
		Annotations: map[string]string{previousController + "/repository": repo}},
		Spec: batchv1.JobSpec{Suspend: new(false)},
	}
	if _, err := jobs.Create(ctx, old, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.queue.Enqueue(ctx, repo, queue.TriggerManual); !apierrors.IsAlreadyExists(err) {
		t.Fatalf("an old Job at the first-run name must cause a visible enqueue conflict; got %v", err)
	}
	e.reconcile()
	if len(e.tokens.minted) != 0 {
		t.Fatal("renod started a worker before drain")
	}
	if err := jobs.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	e.enqueue(repo, queue.TriggerManual, queue.Queued)
	e.reconcile()
	if e.running(repo) != 1 || len(e.tokens.minted) != 1 {
		t.Fatal("renod did not start exactly one worker after drain")
	}
}
