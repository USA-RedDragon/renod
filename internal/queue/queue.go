// Package queue runs Renovate in Kubernetes Jobs. The Jobs are the queue: a
// waiting run is a suspended Job, so a restart loses nothing.
package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

// Trigger is the reason for a run.
type Trigger string

const (
	TriggerSchedule Trigger = "schedule"
	TriggerWebhook  Trigger = "webhook"
	TriggerManual   Trigger = "manual"
)

// urgent runs start before scheduled ones, so that a checked box in the
// Dependency Dashboard does not wait for a whole sweep.
func (t Trigger) urgent() bool { return t != TriggerSchedule }

// Outcome is what Enqueue did.
type Outcome string

const (
	// Queued means a new Job was created.
	Queued Outcome = "queued"
	// AlreadyQueued means a Job of the repository was waiting already.
	AlreadyQueued Outcome = "already queued"
	// AlreadyRunning means a scheduled run was skipped because a Job is running.
	AlreadyRunning Outcome = "already running"
	// Rerun means a Job is running and another will follow it.
	Rerun Outcome = "rerun after the current run"
)

// Credentials supplies a run credential and manages its lifetime.
type Credentials interface {
	Acquire(ctx context.Context, repository string) (vcs.Credential, error)
	Release(ctx context.Context, credential vcs.Credential) error
	Discard(ctx context.Context, credential vcs.Credential)
}

// Queue queues and starts Renovate Jobs.
type Queue struct {
	jobs        batchclient.JobInterface
	secrets     coreclient.SecretInterface
	template    *Template
	tokens      Credentials
	concurrency int
	metrics     *metrics.Metrics
	wake        jobChanges

	// mu serializes the decisions about which Jobs of a repository exist.
	mu chan struct{}

	// retryAt is used only by Reconcile.
	retryAt map[types.UID]time.Time
}

// New returns a queue that keeps its Jobs in the given namespace.
func New(client kubernetes.Interface, namespace string, template *Template, tokens Credentials, concurrency int, m *metrics.Metrics) *Queue {
	return &Queue{
		jobs:        client.BatchV1().Jobs(namespace),
		secrets:     client.CoreV1().Secrets(namespace),
		template:    template,
		tokens:      tokens,
		concurrency: concurrency,
		metrics:     m,
		wake:        make(chan struct{}, 1),
		mu:          make(chan struct{}, 1),
		retryAt:     map[types.UID]time.Time{},
	}
}

type state int

const (
	stateQueued state = iota
	stateRunning
	stateFinished
)

func jobState(job *batchv1.Job) (state, batchv1.JobConditionType) {
	for _, c := range job.Status.Conditions {
		if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
			return stateFinished, c.Type
		}
	}
	if job.Spec.Suspend != nil && *job.Spec.Suspend {
		return stateQueued, ""
	}
	return stateRunning, ""
}

// CheckAPI verifies that this replica can read the queue without reconciling it.
func (q *Queue) CheckAPI(ctx context.Context) error {
	_, err := q.jobs.List(ctx, metav1.ListOptions{Limit: 1})
	return err
}

func (q *Queue) list(ctx context.Context, selector string) ([]batchv1.Job, error) {
	labels := managedSelector
	if selector != "" {
		labels += "," + selector
	}
	list, err := q.jobs.List(ctx, metav1.ListOptions{LabelSelector: labels})
	if err != nil {
		return nil, fmt.Errorf("list Jobs: %w", err)
	}
	return list.Items, nil
}

func (q *Queue) patch(ctx context.Context, job *batchv1.Job, annotations map[string]string, spec map[string]any) (*batchv1.Job, error) {
	patch := map[string]any{"metadata": map[string]any{"resourceVersion": job.ResourceVersion, "annotations": annotations}}
	if spec != nil {
		patch["spec"] = spec
	}
	data, err := json.Marshal(patch)
	if err != nil {
		return nil, err
	}
	updated, err := q.jobs.Patch(ctx, job.Name, types.MergePatchType, data, metav1.PatchOptions{})
	if err != nil {
		return nil, fmt.Errorf("patch Job %s: %w", job.Name, err)
	}
	return updated, nil
}

func (q *Queue) annotate(ctx context.Context, job *batchv1.Job, key, value string) error {
	_, err := q.patch(ctx, job, map[string]string{key: value}, nil)
	return err
}

func (q *Queue) lock(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case q.mu <- struct{}{}:
		if err := ctx.Err(); err != nil {
			q.unlock()
			return err
		}
		return nil
	}
}

func (q *Queue) unlock() { <-q.mu }

// Enqueue queues a run for the repository unless one is waiting already.
func (q *Queue) Enqueue(ctx context.Context, repository string, trigger Trigger) (Outcome, error) {
	if !validRepository(repository) {
		return "", fmt.Errorf("%w: %q", ErrInvalidRepository, repository)
	}
	if err := q.lock(ctx); err != nil {
		return "", err
	}
	defer q.unlock()
	outcome, err := q.enqueueLocked(ctx, repository, trigger, nil)
	if err != nil {
		return "", err
	}
	slog.Debug("Run requested", "repository", repository, "trigger", trigger, "outcome", outcome)
	q.wake.signal()
	return outcome, nil
}

func (q *Queue) enqueueLocked(ctx context.Context, repository string, trigger Trigger, predecessor *batchv1.Job) (Outcome, error) {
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

func (q *Queue) tryEnqueue(ctx context.Context, repository string, trigger Trigger, predecessor *batchv1.Job) (Outcome, error) {
	jobs, err := q.list(ctx, labelRepository+"="+repositoryHash(repository))
	if err != nil {
		return "", err
	}
	// A successor may already have settled this request while we were
	// handing over leadership. Check the same snapshot we use for creation.
	if predecessor != nil && !slices.ContainsFunc(jobs, func(j batchv1.Job) bool {
		return j.UID == predecessor.UID && j.Annotations[annotationSettled] == ""
	}) {
		return AlreadyQueued, nil
	}
	var running *batchv1.Job
	for i := range jobs {
		job := &jobs[i]
		switch s, _ := jobState(job); s {
		case stateQueued:
			if trigger.urgent() && !Trigger(job.Annotations[annotationTrigger]).urgent() {
				return AlreadyQueued, q.annotate(ctx, job, annotationTrigger, string(trigger))
			}
			return AlreadyQueued, nil
		case stateRunning:
			running = job
		case stateFinished:
		}
	}
	if running != nil {
		if !trigger.urgent() {
			return AlreadyRunning, nil
		}
		return Rerun, q.annotate(ctx, running, annotationRerun, string(trigger))
	}
	job := q.template.build(repository, nextName(repository, jobs), trigger, time.Now())
	if _, err := q.jobs.Create(ctx, job, metav1.CreateOptions{}); err != nil {
		return "", fmt.Errorf("create Job %s: %w", job.Name, err)
	}
	return Queued, nil
}
