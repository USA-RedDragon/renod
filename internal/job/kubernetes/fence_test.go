package kubernetes_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const urgent = "test/urgent"

// The fake tracker does not enforce the API server's resourceVersion checks.
func newFenceEnv(t *testing.T, limit int) *env {
	t.Helper()
	e := newEnv(t, limit)
	next := 0
	version := func() string {
		next++
		return fmt.Sprint(next)
	}
	tracker := e.client.Tracker()
	e.client.PrependReactor("*", "*", func(a clienttesting.Action) (bool, runtime.Object, error) {
		r := a.GetResource()
		if r.Resource != "leases" && r.Resource != "jobs" {
			return false, nil, nil
		}
		var observed metav1.Object
		switch act := a.(type) {
		case clienttesting.CreateAction:
			if a.GetVerb() == "create" {
				obj, err := meta.Accessor(act.GetObject())
				if err != nil {
					t.Fatal(err)
				}
				obj.SetResourceVersion(version())
				return false, nil, nil
			}
			observed, _ = meta.Accessor(act.GetObject())
		case clienttesting.PatchAction:
			var patch metav1.PartialObjectMetadata
			if err := json.Unmarshal(act.GetPatch(), &patch); err != nil {
				t.Fatal(err)
			}
			patch.Name = act.GetName()
			observed = &patch
		default:
			return false, nil, nil
		}
		current, err := tracker.Get(r, namespace, observed.GetName())
		if err != nil {
			return true, nil, err
		}
		stored, err := meta.Accessor(current)
		if err != nil {
			t.Fatal(err)
		}
		if stored.GetResourceVersion() != observed.GetResourceVersion() {
			return true, nil, apierrors.NewConflict(r.GroupResource(), observed.GetName(), errors.New("stale write"))
		}
		ok, obj, err := clienttesting.ObjectReaction(tracker)(a)
		if !ok || err != nil {
			return ok, obj, err
		}
		updated, err := meta.Accessor(obj)
		if err != nil {
			t.Fatal(err)
		}
		updated.SetResourceVersion(version())
		return true, obj, tracker.Update(r, obj, namespace)
	})
	return e
}

type pausedStart struct {
	job.Runner
	before, after func()
}

func (p *pausedStart) Start(ctx context.Context, run job.Run, credential vcs.Credential) (job.Run, bool, error) {
	if p.before != nil {
		p.before()
	}
	result, count, err := p.Runner.Start(ctx, run, credential)
	if p.after != nil {
		p.after()
	}
	return result, count, err
}

func TestPausedDispatch(t *testing.T) {
	t.Parallel()
	for _, point := range []string{"before", "during", "after", "twice"} {
		t.Run(point, func(t *testing.T) {
			t.Parallel()
			const limit = 3
			e := newFenceEnv(t, limit)
			for i := range limit {
				e.enqueue(fmt.Sprintf("test/planned%d", i), queue.TriggerSchedule, queue.Queued)
			}
			client := &interleavingClient{Interface: e.client, JobInterface: e.client.BatchV1().Jobs(namespace)}
			paused := &pausedStart{Runner: kubernetes.New(client.BatchV1().Jobs(namespace), client.JobInterface, client.CoreV1().Secrets(namespace), client.CoordinationV1().Leases(namespace), nil, e.tokens)}
			old := job.New(paused, e.tokens, limit, e.metrics)
			takeOver := func() {
				paused.before, paused.after = nil, nil
				for i := range limit {
					e.enqueue(fmt.Sprintf("%s%d", urgent, i), queue.TriggerManual, queue.Queued)
				}
				e.restart(manifest, limit)
				e.reconcile()
				if point == "twice" {
					e.restart(manifest, limit)
					e.reconcile()
				}
			}
			switch point {
			case "before":
				paused.before = takeOver
			case "after":
				paused.after = takeOver
			default:
				client.beforePatch = takeOver
			}
			if err := old.Reconcile(t.Context()); err != nil && !errors.Is(err, job.ErrStartUnknown) {
				t.Fatal(err)
			}
			list, err := client.JobInterface.List(t.Context(), metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			activeCount := 0
			for i := range list.Items {
				if active(&list.Items[i]) {
					activeCount++
				}
			}
			if activeCount != limit {
				t.Fatalf("%d running after handoff, want %d", activeCount, limit)
			}
		})
	}
}

func TestUnknownStartFencedBeforeNextPass(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			t.Parallel()
			e := newFenceEnv(t, 1)
			e.enqueue(recoveryRepo, queue.TriggerSchedule, queue.Queued)
			var delayed clienttesting.PatchAction
			e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
				if delayed == nil {
					delayed, _ = a.(clienttesting.PatchAction)
					return true, nil, io.ErrUnexpectedEOF
				}
				return false, nil, nil
			})
			if err := e.queue.Reconcile(t.Context()); !errors.Is(err, job.ErrStartUnknown) || delayed == nil {
				t.Fatalf("start: %v", err)
			}
			e.enqueue(urgent, queue.TriggerManual, queue.Queued)
			if restart {
				e.restart(manifest, 1)
			}
			e.reconcile()
			_, err := e.client.BatchV1().Jobs(namespace).Patch(t.Context(), delayed.GetName(), delayed.GetPatchType(), delayed.GetPatch(), metav1.PatchOptions{})
			if !apierrors.IsConflict(err) || e.running(urgent) != 1 || e.running(recoveryRepo) != 0 {
				t.Fatalf("late PATCH: %v, running urgent=%d previous=%d", err, e.running(urgent), e.running(recoveryRepo))
			}
		})
	}
}
