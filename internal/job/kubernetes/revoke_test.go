package kubernetes_test

import (
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const deleteSecretVerb = "delete"

func TestRevokeBeforeDeletingSecret(t *testing.T) {
	t.Parallel()
	for _, condition := range []batchv1.JobConditionType{batchv1.JobComplete, batchv1.JobFailed} {
		t.Run(string(condition), func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 1)
			e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
			e.reconcile()
			e.tokens = &tokens{}
			e.restart(manifest, 1)
			e.reconcile()
			if len(e.tokens.revoked) != 0 {
				t.Fatal("revoked a running Job's token")
			}
			name := e.finish(recoveryRepo, condition)
			e.client.PrependReactor(deleteSecretVerb, "secrets", func(a clienttesting.Action) (bool, runtime.Object, error) {
				d, ok := a.(clienttesting.DeleteAction)
				if !ok || d.GetName() != name || d.GetDeleteOptions().Preconditions == nil {
					t.Error("unconditional Secret delete")
				}
				if len(e.tokens.revoked) != 1 || e.tokens.revoked[0] != "token-of-"+recoveryRepo {
					t.Error("deleted before revoking the stored token")
				}
				return false, nil, nil
			})
			e.reconcile()
			e.restart(manifest, 1)
			e.reconcile()
			if len(e.tokens.revoked) != 1 {
				t.Error("expected exactly one revoke")
			}
			if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Error("finished Secret still present")
			}
		})
	}
}

func TestRetryCleanupAfterHandover(t *testing.T) {
	t.Parallel()
	for _, failure := range []string{deleteSecretVerb, "revoke"} {
		t.Run(failure, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t, 2)
			e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
			e.reconcile()
			e.enqueue(recoveryRepo, queue.TriggerWebhook, queue.Rerun)
			name := e.finish(recoveryRepo, batchv1.JobComplete)
			const other = "example-org/mallory"
			e.enqueue(other, queue.TriggerManual, queue.Queued)
			if failure == deleteSecretVerb {
				once := true
				e.client.PrependReactor(deleteSecretVerb, "secrets", func(clienttesting.Action) (bool, runtime.Object, error) {
					if once {
						once = false
						return true, nil, io.ErrUnexpectedEOF
					}
					return false, nil, nil
				})
			} else {
				e.tokens.revokeErr = io.ErrUnexpectedEOF
			}
			if err := e.queue.Reconcile(t.Context()); err == nil {
				t.Error("cleanup failure not reported")
			}
			if e.running(recoveryRepo) != 1 || e.running(other) != 1 {
				t.Fatal("cleanup blocked dispatch")
			}
			if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), name, metav1.GetOptions{}); err != nil {
				t.Fatal("lost token before cleanup")
			}
			e.reconcile()
			if len(e.tokens.revoked) != 1 {
				t.Fatal("expected one attempt before backoff")
			}
			e.tokens.revokeErr = nil
			e.restart(manifest, 2)
			e.reconcile()
			if len(e.tokens.revoked) != 2 || e.tokens.revoked[1] != e.tokens.revoked[0] {
				t.Error("did not retry the original token")
			}
			if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Error("did not clean up after restart")
			}
			if testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("success")) != 0 || len(e.jobs(recoveryRepo)) != 2 {
				t.Error("cleanup replayed settlement")
			}
		})
	}
}

func TestRevocationExpires(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
		e.reconcile()
		name := e.finish(recoveryRepo, batchv1.JobFailed)
		e.tokens.revokeErr = errors.New("unavailable")
		if err := e.queue.Reconcile(t.Context()); err == nil {
			t.Fatal("expected failed revoke")
		}
		time.Sleep(time.Minute)
		if err := e.queue.Reconcile(t.Context()); err == nil || len(e.tokens.revoked) != 2 {
			t.Fatal("missing retry")
		}
		time.Sleep(time.Hour)
		e.reconcile()
		if _, err := e.client.CoreV1().Secrets(namespace).Get(t.Context(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) || e.jobs(recoveryRepo)[0].Spec.TTLSecondsAfterFinished == nil {
			t.Fatal("kept expired token or failed to restore TTL")
		}
	})
}

func TestForeignSecret(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.reconcile()
	name := e.finish(recoveryRepo, batchv1.JobFailed)
	secrets := e.client.CoreV1().Secrets(namespace)
	secret, err := secrets.Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	secret.OwnerReferences[0].UID = "other"
	if _, err := secrets.Update(t.Context(), secret, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = e.queue.Reconcile(t.Context())
	if _, err := secrets.Get(t.Context(), name, metav1.GetOptions{}); err != nil || len(e.tokens.revoked) != 0 {
		t.Fatal("touched another Job's Secret")
	}
}
