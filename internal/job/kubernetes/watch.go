package kubernetes

import (
	"context"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
)

const managedSelector = labelManagedBy + "=" + managedBy

// Older API servers can silently ignore sendInitialEvents. Always start
// with a LIST and watch from its resourceVersion.
type jobListWatch struct{ cache.ListWatch }

func (*jobListWatch) IsWatchListSemanticsUnSupported() bool { return true }

// The reflector only signals changes. Reconcile reads the authoritative
// state, so there is no second copy of the queue to keep in sync.
type jobChanges struct {
	changed func(job.Change)
	waiting map[types.UID]waitingNotice
}

type waitingNotice struct {
	key, repository, trigger, queuedAt string
}

func (c *jobChanges) remember(obj any) (waitingNotice, waitingNotice, bool, bool) {
	j, ok := obj.(*batchv1.Job)
	if !ok || j.UID == "" {
		return waitingNotice{}, waitingNotice{}, false, false
	}
	state, _ := jobState(j)
	if state != stateQueued {
		delete(c.waiting, j.UID)
		return waitingNotice{}, waitingNotice{}, false, false
	}
	previous, known := c.waiting[j.UID]
	next := waitingNotice{j.Labels[labelRepository], j.Annotations[annotationRepository], j.Annotations[annotationTrigger], j.Annotations[annotationQueuedAt]}
	c.waiting[j.UID] = next
	return next, previous, true, known
}

func (c *jobChanges) Add(obj any) error {
	if _, _, waiting, known := c.remember(obj); waiting && !known {
		c.changed(job.Arrival)
	} else {
		c.changed(job.Immediate)
	}
	return nil
}

func (c *jobChanges) Update(obj any) error {
	if next, previous, waiting, known := c.remember(obj); !waiting || !known || next != previous {
		c.changed(job.Immediate)
	}
	return nil
}

func (c *jobChanges) Delete(obj any) error {
	if j, ok := obj.(*batchv1.Job); ok {
		delete(c.waiting, j.UID)
	}
	c.changed(job.Immediate)
	return nil
}

func (c *jobChanges) Replace(items []any, _ string) error {
	clear(c.waiting)
	for _, obj := range items {
		c.remember(obj)
	}
	c.changed(job.Immediate)
	return nil
}

func (*jobChanges) Resync() error { return nil }

func (q *Runner) Watch(ctx context.Context, changed func(job.Change)) {
	// A reflector may return on cancellation before its asynchronous LIST
	// has unwound. Join that request as well before giving up leadership.
	listing := make(chan struct{}, 1)
	watchStarted := false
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
			stream, err := q.watch.Watch(ctx, opts)
			if err == nil {
				if watchStarted {
					changed(job.Immediate)
				}
				watchStarted = true
			}
			return stream, err
		},
	}}
	notices := &jobChanges{changed: changed, waiting: map[types.UID]waitingNotice{}}
	reflector := cache.NewReflectorWithOptions(source, &batchv1.Job{}, notices, cache.ReflectorOptions{Name: managedBy})
	reflector.RunWithContext(ctx)
	listing <- struct{}{}
	<-listing
}
