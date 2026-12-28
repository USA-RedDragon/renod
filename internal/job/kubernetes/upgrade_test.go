package kubernetes_test

import (
	"encoding/json"
	"errors"
	"io"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"
)

const identity = "leader"

func (e *env) term(n int32) {
	e.t.Helper()
	e.termFor(n, identity)
}

func (e *env) termFor(n int32, holder string) {
	e.t.Helper()
	leases := e.client.CoordinationV1().Leases(namespace)
	lease, err := leases.Get(e.t.Context(), "renovate-server", metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		lease = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "renovate-server", UID: "election"}, Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseTransitions: &n}}
		_, err = leases.Create(e.t.Context(), lease, metav1.CreateOptions{})
	} else if err == nil {
		lease.Spec.LeaseTransitions = &n
		lease.Spec.HolderIdentity = &holder
		_, err = leases.Update(e.t.Context(), lease, metav1.UpdateOptions{})
	}
	if err != nil {
		e.t.Fatal(err)
	}
	e.runner.BeginTerm(holder)
}

func TestFenceRetriesStatusConflict(t *testing.T) {
	t.Parallel()
	e := newFenceEnv(t, 1)
	e.term(1)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	conflict := true
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if conflict {
			conflict = false
			return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), recoveryRepo, errors.New("status changed"))
		}
		return false, nil, nil
	})
	e.reconcile()
	if e.running(recoveryRepo) != 1 {
		t.Fatal("status conflict blocked the queue")
	}
}

func TestRepeatedFenceConflictBlocksDispatch(t *testing.T) {
	t.Parallel()
	e := newFenceEnv(t, 1)
	e.term(2)
	e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
	calls := 0
	e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls <= 2 {
			return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), recoveryRepo, errors.New("concurrent write"))
		}
		return false, nil, nil
	})
	if err := e.queue.Reconcile(t.Context()); !apierrors.IsConflict(err) || calls != 2 || len(e.tokens.minted) != 0 {
		t.Fatalf("passes after two conflicts: writes=%d, minted=%d, err=%v", calls, len(e.tokens.minted), err)
	}
	e.reconcile()
	if calls != 4 || e.running(recoveryRepo) != 1 {
		t.Fatal("did not retry the fence before dispatch")
	}
}

func TestLegacyStartAfterUpgrade(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"upgrade", "rollback", "interrupted"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			e := newFenceEnv(t, 1)
			if scenario == "rollback" {
				e.term(1)
				e.reconcile()
			}
			e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
			e.enqueue(urgent, queue.TriggerManual, queue.Queued)
			j := e.jobs(recoveryRepo)[0]
			data, err := json.Marshal(map[string]any{"metadata": map[string]string{"resourceVersion": j.ResourceVersion}, "spec": map[string]bool{"suspend": false}})
			if err != nil {
				t.Fatal(err)
			}
			e.restart(manifest, 1)
			e.term(3)
			if scenario == "interrupted" {
				calls := 0
				e.client.PrependReactor("patch", "jobs", func(clienttesting.Action) (bool, runtime.Object, error) {
					calls++
					if calls == 2 {
						return true, nil, io.ErrUnexpectedEOF
					}
					return false, nil, nil
				})
				if err := e.queue.Reconcile(t.Context()); !errors.Is(err, io.ErrUnexpectedEOF) || len(e.tokens.minted) != 0 {
					t.Fatalf("started before migration completed: %v", err)
				}
				e.restart(manifest, 1)
				e.term(4)
			}
			e.reconcile()
			_, err = e.client.BatchV1().Jobs(namespace).Patch(t.Context(), j.Name, types.MergePatchType, data, metav1.PatchOptions{})
			if !apierrors.IsConflict(err) || e.running(urgent) != 1 || e.running(recoveryRepo) != 0 {
				t.Fatalf("legacy start after upgrade: %v", err)
			}
		})
	}
}
