package job

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
)

const (
	startBackoff  = time.Minute
	startTimeout  = 3 * time.Second
	cleanupBudget = 3 * time.Second
)

var errStartUnknown = errors.New("job start could not be confirmed")

func (q *Queue) start(ctx context.Context, job *batchv1.Job) error {
	repository := job.Annotations[annotationRepository]
	token, err := q.tokens.Acquire(ctx, repository)
	if errors.Is(err, vcs.ErrNotAccessible) {
		if dropErr := q.dropJob(ctx, job); dropErr != nil {
			return dropErr
		}
		slog.Warn("Dropped a run: the repository is no longer accessible", "repository", repository)
		return err
	}
	if err != nil {
		return fmt.Errorf("create the token of %s: %w", repository, err)
	}
	if ctx.Err() != nil {
		q.tokens.Discard(ctx, token)
		return ctx.Err()
	}
	secret := tokenSecret(job, token)
	stored, err := q.secrets.Create(ctx, secret, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		stored, err = q.replaceToken(ctx, job, secret)
	}
	if err != nil {
		q.tokens.Discard(ctx, token)
		if errors.Is(err, errStartUnknown) {
			return errStartUnknown
		}
		return fmt.Errorf("could not store the token of Job %s", job.Name)
	}
	return q.resume(ctx, job, stored)
}

func (q *Queue) resume(ctx context.Context, job *batchv1.Job, stored *corev1.Secret) error {
	// Keep the TTL controller from deleting rerun requests during an outage.
	annotations := map[string]string{}
	if ttl := job.Spec.TTLSecondsAfterFinished; ttl != nil {
		annotations[annotationTTL] = fmt.Sprint(*ttl)
	}
	spec := map[string]any{"suspend": false, "ttlSecondsAfterFinished": nil}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		startCtx, cancel := context.WithTimeout(ctx, startTimeout)
		updated, err := q.patch(startCtx, job, annotations, spec)
		cancel()
		if err == nil {
			q.recordStart(updated)
			return nil
		}
		current, readErr := q.jobs.Get(ctx, job.Name, metav1.GetOptions{})
		if readErr != nil || current.UID != job.UID {
			return errors.Join(errStartUnknown, err, readErr)
		}
		if state, _ := jobState(current); state != stateQueued {
			if !apierrors.IsConflict(err) {
				q.recordStart(current)
			}
			return nil
		}
		if current.Annotations[annotationAttempt] != job.Annotations[annotationAttempt] {
			return errors.Join(errStartUnknown, err)
		}
		// The Job controller can add a Suspended condition while we mint the token.
		if apierrors.IsConflict(err) && attempt == 0 {
			job = current
			continue
		}
		return q.rejectedStart(ctx, stored, err)
	}
}

func (q *Queue) rejectedStart(ctx context.Context, stored *corev1.Secret, err error) error {
	// A transport error may still be in flight. Only remove a token we
	// wrote when the API server definitively rejected the start.
	if !apierrors.IsForbidden(err) && !apierrors.IsInvalid(err) && !apierrors.IsUnauthorized(err) && !apierrors.IsConflict(err) {
		return errors.Join(errStartUnknown, err)
	}
	return errors.Join(err, q.removeToken(ctx, stored, time.Now().Add(cleanupBudget)))
}

func (q *Queue) recordStart(job *batchv1.Job) {
	repository := job.Annotations[annotationRepository]
	trigger := job.Annotations[annotationTrigger]
	q.metrics.RunsStarted.WithLabelValues(trigger).Inc()
	slog.Info("Run started", "repository", repository, "job", job.Name, "trigger", trigger)
}

func entries(jobs []batchv1.Job) []queue.Entry {
	result := make([]queue.Entry, len(jobs))
	for i := range jobs {
		j := &jobs[i]
		e := &result[i]
		e.Key = j.Labels[labelRepository]
		e.Trigger = queue.Trigger(j.Annotations[annotationTrigger])
		switch state, _ := jobState(j); state {
		case stateQueued:
			e.State = queue.Waiting
			queuedAt, err := time.Parse(time.RFC3339Nano, j.Annotations[annotationQueuedAt])
			if err != nil {
				queuedAt = j.CreationTimestamp.Time
			}
			e.QueuedAt = queuedAt
		case stateRunning:
			e.State = queue.Running
		case stateFinished:
			e.State = queue.Finished
			e.PendingRerun = j.Annotations[annotationSettled] == "" && j.Annotations[annotationRerun] != ""
		}
	}
	return result
}

// Reconcile settles finished Jobs and starts waiting ones up to the
// concurrency limit. It must not run concurrently with itself.
func (q *Queue) Reconcile(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	jobs, err := q.list(ctx, "")
	if err != nil {
		return err
	}
	var errs []error
	settled := false
	deadline := time.Now().Add(cleanupBudget)
	for i := range jobs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s, _ := jobState(&jobs[i]); s == stateFinished && jobs[i].Annotations[annotationSettled] != annotationOn && !time.Now().Before(q.retryAt[jobs[i].UID]) {
			errs = append(errs, q.settle(ctx, jobs[i].Name, deadline))
			settled = true
		}
	}
	if settled {
		if jobs, err = q.list(ctx, ""); err != nil {
			return errors.Join(append(errs, err)...)
		}
	}

	return errors.Join(append(errs, q.dispatch(ctx, jobs))...)
}

func (q *Queue) dispatch(ctx context.Context, jobs []batchv1.Job) error {
	values := entries(jobs)
	waiting := map[types.UID]bool{}
	for i, e := range values {
		if e.State == queue.Waiting || (e.State == queue.Finished && jobs[i].Annotations[annotationSettled] == cleanupPending) {
			waiting[jobs[i].UID] = true
		}
	}
	for id := range q.retryAt {
		if !waiting[id] {
			delete(q.retryAt, id)
		}
	}
	var errs []error
	plan := queue.NewPlan(values, q.concurrency)
	for i, ok := plan.Next(); ok; i, ok = plan.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		job := &jobs[i]
		if time.Now().Before(q.retryAt[job.UID]) {
			continue
		}
		err := q.start(ctx, job)
		if errors.Is(err, vcs.ErrNotAccessible) {
			plan.Dropped()
			continue
		}
		if err != nil {
			q.metrics.StartFailures.Inc()
			q.retryAt[job.UID] = time.Now().Add(startBackoff)
			errs = append(errs, err)
			if errors.Is(err, errStartUnknown) {
				break
			}
			continue
		}
		plan.Started(i)
	}
	q.metrics.Queued.Set(float64(plan.Waiting()))
	q.metrics.Running.Set(float64(plan.Running()))
	return errors.Join(append(errs, ctx.Err())...)
}

// Run watches managed Jobs for one leader term and reports each pass to done.
func (q *Queue) Run(ctx context.Context, jobs batchclient.JobInterface, done func(error)) {
	var workers sync.WaitGroup
	workers.Go(func() { q.watchJobs(ctx, jobs) })
	defer workers.Wait()

	for {
		started := time.Now()
		err := q.Reconcile(ctx)
		if ctx.Err() != nil {
			return
		}
		done(err)
		delay := 5 * time.Minute
		if err != nil {
			delay = min(delay, startBackoff)
		}
		for _, at := range q.retryAt {
			if at.After(started) {
				delay = min(delay, time.Until(at))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		case <-q.wake:
		}
	}
}
