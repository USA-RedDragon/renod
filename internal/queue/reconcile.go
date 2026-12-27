package queue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/github"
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
	token, err := q.tokens.RepositoryToken(ctx, repository)
	if errors.Is(err, github.ErrNotInstalled) {
		if dropErr := q.dropJob(ctx, job); dropErr != nil {
			return dropErr
		}
		slog.Warn("Dropped a run: the GitHub App cannot access the repository", "repository", repository)
		return err
	}
	if err != nil {
		return fmt.Errorf("create the token of %s: %w", repository, err)
	}
	if ctx.Err() != nil {
		q.tokens.DiscardToken(ctx, token)
		return ctx.Err()
	}
	secret := tokenSecret(job, token)
	stored, err := q.secrets.Create(ctx, secret, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		stored, err = q.replaceToken(ctx, job, secret)
	}
	if err != nil {
		q.tokens.DiscardToken(ctx, token)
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

func compareQueued(a, b *batchv1.Job) int {
	urgency := func(job *batchv1.Job) int {
		if Trigger(job.Annotations[annotationTrigger]).urgent() {
			return 0
		}
		return 1
	}
	queuedAt := func(job *batchv1.Job) time.Time {
		at, err := time.Parse(time.RFC3339Nano, job.Annotations[annotationQueuedAt])
		if err != nil {
			return job.CreationTimestamp.Time
		}
		return at
	}
	return cmp.Or(cmp.Compare(urgency(a), urgency(b)), queuedAt(a).Compare(queuedAt(b)))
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

func (q *Queue) dispatchState(jobs []batchv1.Job) ([]*batchv1.Job, map[string]bool, int) {
	var queued []*batchv1.Job
	blocked := map[string]bool{}
	count := 0
	waiting := map[types.UID]bool{}
	for i := range jobs {
		switch s, _ := jobState(&jobs[i]); s {
		case stateQueued:
			queued = append(queued, &jobs[i])
			waiting[jobs[i].UID] = true
		case stateRunning:
			blocked[jobs[i].Labels[labelRepository]] = true
			count++
		case stateFinished:
			if jobs[i].Annotations[annotationSettled] == cleanupPending {
				waiting[jobs[i].UID] = true
			}
			// Starting a successor before its predecessor is settled can replay
			// the same rerun on the next pass.
			if jobs[i].Annotations[annotationSettled] == "" && jobs[i].Annotations[annotationRerun] != "" {
				blocked[jobs[i].Labels[labelRepository]] = true
			}
		}
	}
	for uid := range q.retryAt {
		if !waiting[uid] {
			delete(q.retryAt, uid)
		}
	}
	return queued, blocked, count
}

func (q *Queue) dispatch(ctx context.Context, jobs []batchv1.Job) error {
	var errs []error
	queued, blocked, count := q.dispatchState(jobs)
	slices.SortStableFunc(queued, compareQueued)
	left := len(queued)
	for _, job := range queued {
		if err := ctx.Err(); err != nil {
			return err
		}
		if count >= q.concurrency {
			break
		}
		if blocked[job.Labels[labelRepository]] || time.Now().Before(q.retryAt[job.UID]) {
			continue
		}
		err := q.start(ctx, job)
		if errors.Is(err, github.ErrNotInstalled) {
			left--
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
		blocked[job.Labels[labelRepository]] = true
		count++
		left--
	}
	q.metrics.Queued.Set(float64(left))
	q.metrics.Running.Set(float64(count))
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
