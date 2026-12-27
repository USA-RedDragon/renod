package queue_test

import (
	"context"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
)

type interleavingClient struct {
	kubernetes.Interface
	batchclient.BatchV1Interface
	batchclient.JobInterface
	afterList func()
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

func (e *env) manual(repo string, afterList func()) {
	e.t.Helper()
	tmpl, err := queue.ParseTemplate([]byte(manifest), "")
	if err != nil {
		e.t.Fatal(err)
	}
	c := &interleavingClient{e.client, e.client.BatchV1(), e.client.BatchV1().Jobs(namespace), afterList}
	other := queue.New(c, namespace, tmpl, nil, 1, e.metrics)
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
				if len(validation.IsValidLabelValue(v)) != 0 {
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
