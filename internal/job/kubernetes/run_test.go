package kubernetes_test

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	clienttesting "k8s.io/client-go/testing"
)

func TestRetryWithoutJobEvent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		const repo = "example-org/retry"
		e.manual(repo, nil)
		e.tokens.errs[repo] = errors.New("unavailable")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go e.queue.Run(ctx, func(error) {})
		synctest.Wait()
		delete(e.tokens.errs, repo)
		time.Sleep(time.Minute - time.Millisecond)
		synctest.Wait()
		if len(e.tokens.minted) != 1 || e.running(repo) != 0 {
			t.Fatalf("expected a single failed start, got %v", e.tokens.minted)
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if e.running(repo) != 1 {
			t.Fatal("failed start not retried at the one-minute deadline")
		}
	})
}

func TestBusyArrivalsBatchFromFirstArrival(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var passes atomic.Int32
		go e.queue.Run(ctx, func(error) { passes.Add(1) })
		synctest.Wait()
		e.manual("example-org/active", nil)
		synctest.Wait()
		initial := passes.Load()
		for i := range 5 {
			repository := "example-org/batched-" + strconv.Itoa(i)
			if i%2 == 0 {
				e.manual(repository, nil)
			} else {
				if _, err := e.queue.Enqueue(ctx, repository, queue.TriggerSchedule); err != nil {
					t.Fatal(err)
				}
			}
			synctest.Wait()
			if passes.Load() != initial {
				t.Fatalf("arrival %d with all slots occupied triggered a pass before the batch deadline", i)
			}
			time.Sleep(200 * time.Millisecond)
		}
		synctest.Wait()
		if passes.Load() != initial+1 {
			t.Fatalf("got %d passes at batch deadline, want 1", passes.Load()-initial)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if passes.Load() != initial+1 {
			t.Fatalf("batched arrivals triggered %d extra passes", passes.Load()-initial-1)
		}
	})
}

func TestSuspendedJobStatusDoesNotWake(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		e.manual("example-org/active", nil)
		const waiting = "example-org/waiting"
		e.enqueue(waiting, queue.TriggerSchedule, queue.Queued)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var passes atomic.Int32
		go e.queue.Run(ctx, func(error) { passes.Add(1) })
		synctest.Wait()
		initial := passes.Load()
		jobs := e.client.BatchV1().Jobs(namespace)
		j := e.jobs(waiting)[0]
		j.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobSuspended, Status: "True"}}
		if _, err := jobs.UpdateStatus(ctx, &j, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if passes.Load() != initial {
			t.Fatalf("suspended Job status triggered %d extra passes", passes.Load()-initial)
		}
		if _, err := e.runner.Enqueue(ctx, waiting, queue.TriggerWebhook, nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if passes.Load() != initial+1 {
			t.Fatal("external promotion did not wake the controller immediately")
		}
	})
}

func TestBusyArrivalCannotPostponeCleanupRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		const finished, active = "example-org/finished", "example-org/active"
		e.manual(finished, nil)
		e.tokens.revokeErr = errors.New("temporarily unavailable")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go e.queue.Run(ctx, func(error) {})
		synctest.Wait()
		if e.running(finished) != 1 {
			t.Fatal("first Job did not start")
		}
		e.manual(active, nil)
		synctest.Wait()
		e.finish(finished, batchv1.JobComplete)
		synctest.Wait()
		if e.running(active) != 1 {
			t.Fatal("failed cleanup must not occupy the next Job's slot")
		}

		time.Sleep(time.Minute - time.Millisecond)
		e.tokens.mu.Lock()
		e.tokens.revokeErr = nil
		e.tokens.mu.Unlock()
		e.manual("example-org/new-arrival", nil)
		synctest.Wait()
		const settled = "renovate-server/settled"
		if e.jobs(finished)[0].Annotations[settled] != "cleanup-pending" {
			t.Fatal("cleanup retried before its deadline")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		if e.jobs(finished)[0].Annotations[settled] != "true" {
			t.Fatal("arrival batch delayed credential cleanup at its retry deadline")
		}
	})
}

func TestExternalJobChanges(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		passes := 0
		go e.queue.Run(ctx, func(err error) {
			if err != nil {
				t.Error(err)
			}
			passes++
		})
		synctest.Wait()
		const first, second, third = "example-org/one", "example-org/two", "example-org/three"
		e.manual(first, nil)
		synctest.Wait()
		if e.running(first) != 1 {
			t.Fatal("external enqueue did not start a Job")
		}
		e.manual(second, nil)
		synctest.Wait()
		e.finish(first, batchv1.JobComplete)
		synctest.Wait()
		if e.jobs(first)[0].Annotations["renovate-server/settled"] == "" || e.running(second) != 1 {
			t.Fatal("completion did not settle and free the slot")
		}
		e.manual(third, nil)
		synctest.Wait()
		if err := e.client.BatchV1().Jobs(namespace).Delete(ctx, e.jobs(second)[0].Name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if e.running(third) != 1 {
			t.Fatal("delete did not free the slot")
		}
		before := passes
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if passes != before {
			t.Errorf("%d extra passes while idle", passes-before)
		}
	})
}

func TestWatchTerm(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		var stream *watch.RaceFreeFakeWatcher
		e.client.PrependWatchReactor("jobs", func(a clienttesting.Action) (bool, watch.Interface, error) {
			wa, ok := a.(clienttesting.WatchAction)
			if !ok || wa.GetNamespace() != namespace || wa.GetWatchRestrictions().Labels.String() != "app.kubernetes.io/managed-by=renovate-server" {
				t.Error("watch not scoped to managed Jobs")
			}
			stream = watch.NewRaceFreeFake()
			return true, stream, nil
		})
		for range 3 {
			ctx, cancel := context.WithCancel(t.Context())
			joined := make(chan struct{})
			go func() {
				defer close(joined)
				e.queue.Run(ctx, func(error) {})
			}()
			synctest.Wait()
			if stream == nil || stream.IsStopped() {
				cancel()
				t.Fatal("term has no active watch")
			}
			cancel()
			<-joined
			if !stream.IsStopped() {
				t.Fatal("watch survived term")
			}
		}
	})
}

func TestCoalesceDuringPass(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		stream := watch.NewRaceFreeFake()
		e.client.PrependWatchReactor("jobs", func(clienttesting.Action) (bool, watch.Interface, error) {
			return true, stream, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		passes := 0
		var block chan struct{}
		go e.queue.Run(ctx, func(error) {
			passes++
			if block != nil {
				select {
				case <-block:
				case <-ctx.Done():
				}
			}
		})
		synctest.Wait()
		before := passes
		block = make(chan struct{})
		stream.Add(&batchv1.Job{})
		synctest.Wait()
		if passes != before+1 {
			t.Fatal("add did not trigger one pass")
		}
		for range 20 {
			stream.Modify(&batchv1.Job{})
		}
		synctest.Wait()
		if passes != before+1 {
			t.Fatal("overlapping passes")
		}
		close(block)
		synctest.Wait()
		if passes != before+2 {
			t.Fatalf("got %d follow-up passes, want one", passes-before-1)
		}
	})
}

type slowListClient struct {
	*interleavingClient
	release chan struct{}
}

func (c *slowListClient) BatchV1() batchclient.BatchV1Interface { return c }
func (c *slowListClient) Jobs(string) batchclient.JobInterface  { return c }

func (c *slowListClient) List(ctx context.Context, opts metav1.ListOptions) (*batchv1.JobList, error) {
	if opts.ResourceVersion == "0" {
		<-ctx.Done()
		<-c.release
		return nil, ctx.Err()
	}
	return c.JobInterface.List(ctx, opts)
}

func TestSlowInitialList(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		const first, second = "example-org/initial", "example-org/later"
		e.manual(first, nil)
		client := &slowListClient{&interleavingClient{Interface: e.client, JobInterface: e.client.BatchV1().Jobs(namespace)}, make(chan struct{})}
		q := job.New(kubernetes.New(client.BatchV1().Jobs(namespace), e.client.BatchV1().Jobs(namespace), client.CoreV1().Secrets(namespace), client.CoordinationV1().Leases(namespace), nil, e.tokens), e.tokens, 1, e.metrics)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		defer close(client.release)
		joined := make(chan struct{})
		go func() {
			defer close(joined)
			q.Run(ctx, func(error) {})
		}()
		synctest.Wait()
		if e.running(first) != 1 {
			t.Fatal("initial pass waited for the reflector")
		}
		e.finish(first, batchv1.JobComplete)
		e.manual(second, nil)
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if e.running(second) != 1 {
			t.Fatal("queue stopped while watch was unavailable")
		}
		cancel()
		synctest.Wait()
		select {
		case <-joined:
			t.Fatal("term returned with the reflector list still in flight")
		default:
		}
	})
}

func TestRelistAfterExpiredWatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t, 1)
		var stream *watch.RaceFreeFakeWatcher
		e.client.PrependWatchReactor("jobs", func(clienttesting.Action) (bool, watch.Interface, error) {
			stream = watch.NewRaceFreeFake()
			return true, stream, nil
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go e.queue.Run(ctx, func(error) {})
		synctest.Wait()
		const repo = "example-org/missed"
		e.manual(repo, nil)
		old := stream
		if old == nil {
			t.Fatal("watch did not start")
		}
		old.Error(&metav1.Status{Status: metav1.StatusFailure, Reason: metav1.StatusReasonExpired, Code: 410})
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if stream == old || e.running(repo) != 1 {
			t.Fatal("relist did not recover missed enqueue")
		}
	})
}
