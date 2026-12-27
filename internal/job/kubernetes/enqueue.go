package kubernetes

import (
	"context"
	"fmt"
	"slices"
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
	// A successor may already have settled this request while we were
	// handing over leadership. Check the same snapshot we use for creation.
	if predecessor != nil && !slices.ContainsFunc(jobs, func(j batchv1.Job) bool {
		return !damaged[j.Name] && string(j.UID) == predecessor.ID && j.Annotations[annotationSettled] == ""
	}) {
		return queue.AlreadyQueued, nil
	}
	entries := make([]queue.Entry, len(jobs))
	for i := range jobs {
		if damaged[jobs[i].Name] {
			// Reserve the name for nextName without promoting or rerunning this Job.
			entries[i].State = queue.Finished
			continue
		}
		if q.names.Canonical(jobs[i].Annotations[annotationRepository]) != key {
			return "", ErrForeign
		}
		entries[i] = describe(&jobs[i]).Entry
	}
	outcome, index := queue.Decide(entries, trigger)
	if index >= 0 {
		key := annotationTrigger
		if outcome == queue.Rerun {
			key = annotationRerun
		}
		return outcome, q.annotate(ctx, &jobs[index], key, string(trigger))
	}
	if outcome != queue.Queued {
		return outcome, nil
	}
	job := q.template.build(repository, key, nextName(key, jobs), trigger, time.Now())
	q.stamp(job.Labels)
	q.stamp(job.Spec.Template.Labels)
	if _, err := q.jobs.Create(ctx, job, metav1.CreateOptions{}); err != nil {
		return "", fmt.Errorf("create Job %s: %w", job.Name, err)
	}
	return queue.Queued, nil
}
