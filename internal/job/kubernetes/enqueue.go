package kubernetes

import (
	"context"
	"fmt"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Enqueue retries a decision when the snapshot changes under it.
func (q *Runner) Enqueue(ctx context.Context, repository string, trigger queue.Trigger, predecessor *job.Run) (queue.Outcome, error) {
	const attempts = 5
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		outcome, err := q.tryEnqueue(ctx, repository, trigger, predecessor)
		if attempt == attempts || (!apierrors.IsAlreadyExists(err) && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err)) {
			return outcome, err
		}
	}
}

// All enqueuers seeing the same history race to create the same successor.
// Ignore predecessors with an existing successor, even on a timestamp tie.
func nextName(repository string, jobs []batchv1.Job) string {
	used := make(map[string]bool, len(jobs))
	for i := range jobs {
		used[jobs[i].Name] = true
	}
	var latest *batchv1.Job
	for i := range jobs {
		job := &jobs[i]
		if used[jobName(repository, string(job.UID))] {
			continue
		}
		if latest == nil || latest.CreationTimestamp.Before(&job.CreationTimestamp) || (latest.CreationTimestamp.Equal(&job.CreationTimestamp) && latest.Name < job.Name) {
			latest = job
		}
	}
	if latest == nil {
		return jobName(repository, "")
	}
	return jobName(repository, string(latest.UID))
}

func (q *Runner) tryEnqueue(ctx context.Context, repository string, trigger queue.Trigger, predecessor *job.Run) (queue.Outcome, error) {
	key := q.names.Canonical(repository)
	jobs, damaged, err := q.list(ctx, labelRepository+"="+repositoryHash(key))
	if err != nil {
		return "", err
	}
	entries := make([]queue.Entry, len(jobs))
	var previous job.Run
	for i := range jobs {
		if damaged[jobs[i].Name] {
			// Reserve the name for nextName without promoting or rerunning this Job.
			entries[i].State = queue.Finished
			continue
		}
		if q.names.Canonical(jobs[i].Annotations[annotationRepository]) != key {
			return "", ErrForeign
		}
		run := describe(&jobs[i])
		entries[i] = run.Entry
		if predecessor != nil && run.ID == predecessor.ID && run.State == queue.Finished && !run.Settled && !run.CleanupPending {
			previous = run
		}
	}
	if predecessor != nil && previous.ID == "" {
		return queue.AlreadyQueued, nil
	}
	outcome, index := queue.Decide(entries, trigger)
	if index >= 0 {
		if outcome == queue.Rerun {
			return outcome, q.annotate(ctx, &jobs[index], annotationRerun, string(trigger))
		}
		annotations := map[string]string{annotationTrigger: string(trigger)}
		if entries[index].Trigger == queue.TriggerRetry {
			annotations[annotationRetryCount] = ""
			annotations[annotationNotBefore] = ""
			annotations[annotationQueuedAt] = time.Now().UTC().Format(time.RFC3339Nano)
		}
		_, err := q.patch(ctx, &jobs[index], annotations, nil)
		return outcome, err
	}
	if outcome != queue.Queued {
		return outcome, nil
	}
	name := nextName(key, jobs)
	queued := q.template.build(repository, key, name, trigger, time.Now())
	if trigger == queue.TriggerRetry && !scheduleRetry(queued, previous, key) {
		return queue.AlreadyQueued, nil
	}
	q.stamp(queued.Labels)
	q.stamp(queued.Spec.Template.Labels)
	if _, err := q.jobs.Create(ctx, queued, metav1.CreateOptions{}); err != nil {
		return "", fmt.Errorf("create Job %s: %w", queued.Name, err)
	}
	return queue.Queued, nil
}
