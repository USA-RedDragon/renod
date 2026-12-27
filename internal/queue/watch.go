package queue

import (
	"context"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	"k8s.io/client-go/tools/cache"
)

const managedSelector = labelManagedBy + "=" + managedBy

// Older API servers can silently ignore sendInitialEvents. Always start
// with a LIST and watch from its resourceVersion.
type jobListWatch struct{ cache.ListWatch }

func (*jobListWatch) IsWatchListSemanticsUnSupported() bool { return true }

// The reflector only signals changes. Reconcile reads the authoritative
// state, so there is no second copy of the queue to keep in sync.
type jobChanges chan struct{}

func (c jobChanges) signal() {
	select {
	case c <- struct{}{}:
	default:
	}
}

func (c jobChanges) Add(any) error               { c.signal(); return nil }
func (c jobChanges) Update(any) error            { c.signal(); return nil }
func (c jobChanges) Delete(any) error            { c.signal(); return nil }
func (c jobChanges) Replace([]any, string) error { c.signal(); return nil }
func (jobChanges) Resync() error                 { return nil }

func (q *Queue) watchJobs(ctx context.Context, jobs batchclient.JobInterface) {
	// A reflector may return on cancellation before its asynchronous LIST
	// has unwound. Join that request as well before giving up leadership.
	listing := make(chan struct{}, 1)
	source := &jobListWatch{cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
			listing <- struct{}{}
			defer func() { <-listing }()
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			opts.LabelSelector = managedSelector
			return q.jobs.List(ctx, opts)
		},
		WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			opts.LabelSelector = managedSelector
			return jobs.Watch(ctx, opts)
		},
	}}
	reflector := cache.NewReflectorWithOptions(source, &batchv1.Job{}, q.wake, cache.ReflectorOptions{Name: managedBy})
	reflector.RunWithContext(ctx)
	listing <- struct{}{}
	<-listing
}
