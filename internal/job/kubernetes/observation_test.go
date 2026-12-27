package kubernetes_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

const observationParallelism = 8

type observationCleanup struct {
	job.Runner
	entered       chan<- string
	unblock       <-chan struct{}
	fail, abandon string
}

func (r observationCleanup) Cleanup(ctx context.Context, run job.Run, deadline time.Time) error {
	r.entered <- run.Name
	if run.Name == r.abandon {
		<-ctx.Done()
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.unblock:
	}
	if run.Name == r.fail {
		return io.ErrUnexpectedEOF
	}
	return r.Runner.Cleanup(ctx, run, deadline)
}

func (e *env) completedObservationBatch() [observationParallelism]string {
	e.t.Helper()
	var repos, names [observationParallelism]string
	for i := range repos {
		repos[i] = fmt.Sprintf("example-org/observation-%d", i)
		e.enqueue(repos[i], queue.TriggerSchedule, queue.Queued)
	}
	time.Sleep(9 * time.Second)
	e.reconcile()
	e.enqueue(repos[2], queue.TriggerManual, queue.Rerun)
	start := time.Now()
	time.Sleep(observationParallelism * time.Second)
	for i, repo := range repos {
		j := e.jobs(repo)[0]
		if !active(&j) {
			e.t.Fatalf("%s did not start", repo)
		}
		condition := batchv1.JobComplete
		if i%2 != 0 {
			condition = batchv1.JobFailed
		}
		j.Status.StartTime = new(metav1.NewTime(start))
		j.Status.Conditions = []batchv1.JobCondition{{
			Type: condition, Status: corev1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(start.Add(time.Duration(i+1) * time.Second)),
		}}
		if _, err := e.client.BatchV1().Jobs(namespace).UpdateStatus(e.t.Context(), &j, metav1.UpdateOptions{}); err != nil {
			e.t.Fatal(err)
		}
		names[i] = j.Name
	}
	return names
}

func (e *env) assertObservation(success, failure, runCount, runSum, waitCount, waitSum string) {
	e.t.Helper()
	e.assertMetric(`renovate_server_runs_finished_total{result="success"}`, success)
	e.assertMetric(`renovate_server_runs_finished_total{result="failure"}`, failure)
	e.assertMetric(runSeconds+"_count", runCount)
	e.assertMetric(runSeconds+"_sum", runSum)
	e.assertMetric(waitSeconds+"_count", waitCount)
	e.assertMetric(waitSeconds+"_sum", waitSum)
}

func (e *env) assertSettlement(name, want string) {
	e.t.Helper()
	j, err := e.client.BatchV1().Jobs(namespace).Get(e.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		e.t.Fatal(err)
	}
	if got := j.Annotations["renovate-server/settled"]; got != want {
		e.t.Errorf("settlement of %s = %q, want %q", name, got, want)
	}
}

func TestRunObservationsAcrossCleanupHandover(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newFenceEnv(t, observationParallelism)
		names := e.completedObservationBatch()
		reject := errors.New("settlement rejected")
		rejectOldSettle := true
		e.client.PrependReactor("patch", "jobs", func(a clienttesting.Action) (bool, runtime.Object, error) {
			if p, ok := a.(clienttesting.PatchAction); ok && p.GetName() == names[3] && rejectOldSettle {
				return true, nil, reject
			}
			return false, nil, nil
		})

		entered := make(chan string, observationParallelism)
		unblock := make(chan struct{})
		runner := observationCleanup{e.runner, entered, unblock, names[0], names[1]}
		old := job.New(runner, e.tokens, observationParallelism, e.metrics)
		ctx, cancel := context.WithCancel(t.Context())
		joined := make(chan struct{})
		var oldErr error
		go func() {
			defer close(joined)
			oldErr = old.Reconcile(ctx)
		}()
		defer func() { cancel(); <-joined }()

		synctest.Wait()
		if got := len(entered); got != len(names) {
			t.Fatalf("%d cleanup workers entered concurrently, want %d", got, len(names))
		}
		inFlight := make(map[string]bool, len(names))
		for range names {
			inFlight[<-entered] = true
		}
		for _, name := range names {
			if !inFlight[name] {
				t.Fatalf("no in-flight cleanup for %s", name)
			}
		}
		e.assertSettlement(names[2], "cleanup-pending")
		e.assertObservation("1", "0", "1", "3", "9", "72")

		close(unblock)
		synctest.Wait()
		e.assertSettlement(names[0], "cleanup-pending")
		e.assertSettlement(names[1], "")
		e.assertSettlement(names[2], "true")
		e.assertSettlement(names[3], "")
		e.assertObservation("4", "2", "6", "30", "9", "72")
		cancel()
		<-joined
		if !errors.Is(oldErr, context.Canceled) || !errors.Is(oldErr, io.ErrUnexpectedEOF) || !errors.Is(oldErr, reject) {
			t.Fatalf("outgoing term error = %v, want cancellation, cleanup failure, and rejected settlement", oldErr)
		}

		previous := *e
		rejectOldSettle = false
		e.restart(manifest, observationParallelism)
		e.reconcile()
		e.assertObservation("0", "2", "2", "6", "0", "0")
		for _, name := range names {
			e.assertSettlement(name, "true")
		}
		e.reconcile()
		e.assertObservation("0", "2", "2", "6", "0", "0")
		previous.assertObservation("4", "2", "6", "30", "9", "72")
	})
}
