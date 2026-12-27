package kubernetes_test

import (
	"slices"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPreviousRunFormat(t *testing.T) {
	t.Parallel()
	const (
		repo    = "Example-Org/App"
		first   = "renovate-app-d57ebb97bf284a5c"
		next    = "renovate-app-42c6260c14a08084"
		hash    = "43d2e89d95079f38"
		managed = "app.kubernetes.io/managed-by"
		owner   = "renovate-server"
		expiry  = "renovate-server/token-expires-by"
		trigger = "renovate-server/trigger"
	)
	e := newEnv(t, 1)
	suspended := true
	ttl := int32(27)
	previous := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: first, Namespace: namespace, UID: "legacy-1", ResourceVersion: "7",
			Labels:      map[string]string{managed: owner, "renovate-server/repository-hash": hash},
			Annotations: map[string]string{repoAnnotation: repo, trigger: "schedule", "renovate-server/queued-at": "2026-01-01T00:00:00Z"}},
		Spec: batchv1.JobSpec{Suspend: &suspended, TTLSecondsAfterFinished: &ttl},
	}
	if err := e.client.Tracker().Add(previous); err != nil {
		t.Fatal(err)
	}
	old := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: first, Namespace: namespace, UID: "legacy-secret", ResourceVersion: "8",
		Labels: map[string]string{managed: owner}, Annotations: map[string]string{expiry: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)},
		OwnerReferences: []metav1.OwnerReference{{Name: first, Kind: "Job", APIVersion: "batch/v1", UID: previous.UID}}},
		Data: map[string][]byte{"token": []byte(previousToken)}}
	if err := e.client.Tracker().Add(old); err != nil {
		t.Fatal(err)
	}
	e.enqueue(repo, queue.TriggerWebhook, queue.AlreadyQueued)
	e.reconcile()
	jobs := e.client.BatchV1().Jobs(namespace)
	current, err := jobs.Get(t.Context(), first, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !active(current) || current.Spec.TTLSecondsAfterFinished != nil || current.Annotations["renovate-server/ttl-seconds-after-finished"] != "27" || current.Annotations[trigger] != "webhook" || !slices.Equal(e.tokens.revoked, []string{previousToken}) {
		t.Fatal("did not resume the previous suspended run in place")
	}
	e.enqueue(repo, queue.TriggerManual, queue.Rerun)
	e.finish(repo, batchv1.JobComplete)
	e.restart(manifest, 1)
	e.reconcile()
	prior, err := jobs.Get(t.Context(), first, metav1.GetOptions{})
	if err != nil || prior.Spec.TTLSecondsAfterFinished == nil || *prior.Spec.TTLSecondsAfterFinished != ttl || prior.Annotations["renovate-server/settled"] != "true" {
		t.Fatalf("previous run not settled: %v", err)
	}
	successor, err := jobs.Get(t.Context(), next, metav1.GetOptions{})
	if err != nil || !active(successor) || successor.Annotations[trigger] != "manual" || successor.Labels["renovate-server/repository-hash"] != hash {
		t.Fatalf("incorrect successor: %v", err)
	}
	secrets := e.client.CoreV1().Secrets(namespace)
	if _, err := secrets.Get(t.Context(), first, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("previous Secret retained")
	}
	stored, err := secrets.Get(t.Context(), next, metav1.GetOptions{})
	if err != nil || len(stored.OwnerReferences) != 1 || stored.OwnerReferences[0].UID != successor.UID || string(stored.Data["token"]) != "token-of-"+repo || stored.Annotations[expiry] == "" {
		t.Fatalf("incorrect successor credential: %v", err)
	}
}
