package kubernetes_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

type gatedCleanupRunner struct {
	job.Runner
	release <-chan struct{}
}

func (r gatedCleanupRunner) Watch(ctx context.Context, _ func(job.Change)) { <-ctx.Done() }

func (r gatedCleanupRunner) Cleanup(ctx context.Context, run job.Run, deadline time.Time) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.release:
		return r.Runner.Cleanup(ctx, run, deadline)
	}
}

func TestCleanupWakeFencesLateStartBeforeDispatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const completed, first, second = "example-org/completed", "example-org/first", "example-org/second"
		e := newFenceEnv(t, 1)
		e.enqueue(completed, queue.TriggerSchedule, queue.Queued)
		e.reconcile()
		completedName := e.finish(completed, batchv1.JobComplete)
		e.enqueue(first, queue.TriggerManual, queue.Queued)
		e.enqueue(second, queue.TriggerSchedule, queue.Queued)
		firstName := e.jobs(first)[0].Name
		var delayed clienttesting.PatchAction
		e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
			p, ok := a.(clienttesting.PatchAction)
			if !ok || p.GetName() != firstName || delayed != nil {
				return false, nil, nil
			}
			var patch batchv1.Job
			if err := json.Unmarshal(p.GetPatch(), &patch); err != nil {
				return true, nil, err
			}
			if patch.Spec.Suspend != nil && !*patch.Spec.Suspend {
				delayed = p
				return true, nil, io.ErrUnexpectedEOF
			}
			return false, nil, nil
		})
		release := make(chan struct{})
		controller := job.New(gatedCleanupRunner{Runner: e.runner, release: release}, e.tokens, 1, e.metrics)
		ctx, cancel := context.WithCancel(t.Context())
		joined := make(chan struct{})
		passes := make(chan error, 4)
		go func() {
			defer close(joined)
			controller.Run(ctx, func(err error) { passes <- err })
		}()
		defer func() { cancel(); <-joined }()
		synctest.Wait()
		select {
		case err := <-passes:
			if !errors.Is(err, job.ErrStartUnknown) || delayed == nil || e.running(first)+e.running(second) != 0 {
				t.Fatalf("first start was not ambiguous with both Jobs waiting: %v", err)
			}
		default:
			t.Fatal("cleanup prevented even attempting the first start")
		}
		close(release)
		synctest.Wait()
		if _, err := e.client.CoreV1().Secrets(namespace).Get(ctx, completedName, metav1.GetOptions{}); !apierrors.IsNotFound(err) || e.running(second) != 1 {
			t.Fatalf("cleanup wake did not start the second Job: %v", err)
		}
		_, err := e.client.BatchV1().Jobs(namespace).Patch(ctx, delayed.GetName(), delayed.GetPatchType(), delayed.GetPatch(), metav1.PatchOptions{})
		if !apierrors.IsConflict(err) || e.running(first) != 0 || e.running(second) != 1 {
			t.Fatalf("late PATCH: %v, running first=%d second=%d", err, e.running(first), e.running(second))
		}
	})
}
