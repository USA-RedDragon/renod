package kubernetes_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/kubernetes"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgo "k8s.io/client-go/kubernetes"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
)

type interleavingClient struct {
	clientgo.Interface
	batchclient.BatchV1Interface
	batchclient.JobInterface
	afterList   func()
	beforePatch func()
}

func (c *interleavingClient) BatchV1() batchclient.BatchV1Interface { return c }
func (c *interleavingClient) Jobs(string) batchclient.JobInterface  { return c }
func (c *interleavingClient) List(ctx context.Context, opts metav1.ListOptions) (*batchv1.JobList, error) {
	list, err := c.JobInterface.List(ctx, opts)
	if f := c.afterList; f != nil {
		c.afterList = nil
		f()
	}
	return list, err
}

func (c *interleavingClient) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (*batchv1.Job, error) {
	if f := c.beforePatch; f != nil {
		c.beforePatch = nil
		f()
	}
	var patch batchv1.Job
	if err := json.Unmarshal(data, &patch); err != nil {
		return nil, err
	}
	current, err := c.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if patch.ResourceVersion != "" && patch.ResourceVersion != current.ResourceVersion {
		return nil, apierrors.NewConflict(batchv1.Resource("jobs"), name, errors.New("stale patch"))
	}
	return c.JobInterface.Patch(ctx, name, pt, data, opts, subresources...)
}

func (e *env) manual(repo string, afterList func()) {
	e.t.Helper()
	tmpl, err := kubernetes.ParseTemplate([]byte(manifest), testPlatform())
	if err != nil {
		e.t.Fatal(err)
	}
	c := &interleavingClient{e.client, e.client.BatchV1(), e.client.BatchV1().Jobs(namespace), afterList, nil}
	other := job.New(kubernetes.New(c.BatchV1().Jobs(namespace), e.client.BatchV1().Jobs(namespace), c.CoreV1().Secrets(namespace), e.client.CoordinationV1().Leases(namespace), tmpl, nil), nil, 1, e.metrics)
	if _, err := other.Enqueue(e.t.Context(), repo, queue.TriggerManual); err != nil {
		e.t.Fatal(err)
	}
}

func TestIndependentEnqueue(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	repo := "org/" + strings.Repeat("_A.", 32)
	for n := 1; n <= 3; n++ {
		e.manual(strings.ToUpper(repo), func() { e.enqueue(repo, queue.TriggerSchedule, queue.Queued) })
		list, err := e.client.BatchV1().Jobs(namespace).List(t.Context(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(list.Items) != n {
			t.Fatalf("got %d jobs, want %d including history", len(list.Items), n)
		}
		for _, job := range list.Items {
			if len(validation.IsDNS1123Label(job.Name)) != 0 {
				t.Errorf("invalid job name %q", job.Name)
			}
			for _, v := range job.Labels {
				if len(content.IsLabelValue(v)) != 0 {
					t.Errorf("invalid label %q", v)
				}
			}
			if *job.Spec.Suspend && job.Annotations["renovate-server/trigger"] != string(queue.TriggerManual) {
				t.Fatal("lost urgent request")
			}
		}
		e.reconcile()
		e.finish(repo, batchv1.JobComplete)
		e.reconcile()
	}
}

func TestLateManualRerun(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	const repo = "test/late"
	e.enqueue(repo, queue.TriggerSchedule, queue.Queued)
	e.reconcile()
	jobs := e.client.BatchV1().Jobs(namespace)
	job := e.jobs(repo)[0]
	job.ResourceVersion = "1"
	if _, err := jobs.Update(t.Context(), &job, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	e.manual(repo, func() {
		e.finish(repo, batchv1.JobComplete)
		e.reconcile()
		done := e.jobs(repo)[0]
		done.ResourceVersion = "2"
		if _, err := jobs.Update(t.Context(), &done, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	})
	e.reconcile()
	if e.running(repo) != 1 {
		t.Error("manual request lost after settlement")
	}
}

func TestHandoverDuringSettle(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	e.reconcile()
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Rerun)
	e.finish(recoveryRepo, batchv1.JobComplete)
	client := &interleavingClient{e.client, e.client.BatchV1(), e.client.BatchV1().Jobs(namespace), e.reconcile, nil}
	tmpl, err := kubernetes.ParseTemplate([]byte(manifest), testPlatform())
	if err != nil {
		t.Fatal(err)
	}
	old := job.New(kubernetes.New(client.BatchV1().Jobs(namespace), e.client.BatchV1().Jobs(namespace), client.CoreV1().Secrets(namespace), e.client.CoordinationV1().Leases(namespace), tmpl, e.tokens), e.tokens, 1, e.metrics)
	if err := old.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(e.metrics.RunsFinished.WithLabelValues("success")) != 1 {
		t.Error("settled twice")
	}
	e.finish(recoveryRepo, batchv1.JobComplete)
	e.reconcile()
	if len(e.jobs(recoveryRepo)) != 2 {
		t.Fatal("old pass replayed rerun after handover")
	}
}

func TestCanceledLeaderDoesNotStart(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(recoveryRepo, queue.TriggerManual, queue.Queued)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := &interleavingClient{e.client, e.client.BatchV1(), e.client.BatchV1().Jobs(namespace), cancel, nil}
	old := job.New(kubernetes.New(client.BatchV1().Jobs(namespace), e.client.BatchV1().Jobs(namespace), client.CoreV1().Secrets(namespace), e.client.CoordinationV1().Leases(namespace), nil, e.tokens), e.tokens, 1, e.metrics)
	if err := old.Reconcile(ctx); !errors.Is(err, context.Canceled) || len(e.tokens.minted) != 0 {
		t.Fatalf("leader canceled after list: err=%v, minted=%d", err, len(e.tokens.minted))
	}
	e.reconcile()
	if e.running(recoveryRepo) != 1 {
		t.Error("successor failed to start job")
	}
}

func TestHandoverDuringStart(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	e.enqueue(metricRepo, queue.TriggerManual, queue.Queued)
	jobs := e.client.BatchV1().Jobs(namespace)
	setVersion := func(rv string) {
		job := e.jobs(metricRepo)[0]
		job.ResourceVersion = rv
		if _, err := jobs.Update(t.Context(), &job, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	setVersion("1")
	client := &interleavingClient{e.client, e.client.BatchV1(), jobs, nil, func() {
		e.reconcile()
		setVersion("2")
	}}
	old := job.New(kubernetes.New(client.BatchV1().Jobs(namespace), e.client.BatchV1().Jobs(namespace), client.CoreV1().Secrets(namespace), e.client.CoordinationV1().Leases(namespace), nil, e.tokens), e.tokens, 1, e.metrics)
	if err := old.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if e.running(metricRepo) != 1 || testutil.ToFloat64(e.metrics.RunsStarted.WithLabelValues(string(queue.TriggerManual))) != 1 {
		t.Error("late unsuspend counted a second start")
	}
	e.assertMetric(waitSeconds+"_count", "1")
}
