// Package kubernetes persists Renovate runs as Kubernetes Jobs and their credentials as Secrets.
package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	coordination "k8s.io/client-go/kubernetes/typed/coordination/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
)

var _ job.Runner = (*Runner)(nil)

// Runner stores waiting runs as suspended Jobs and starts them in place.
type Runner struct {
	binding  vcs.Binding
	names    vcs.Names
	identity string
	leases   coordination.LeaseInterface
	cursor   *coordinationv1.Lease
	jobs     batchclient.JobInterface
	watch    batchclient.JobInterface
	secrets  coreclient.SecretInterface
	template *Template
	cleanup  vcs.CredentialCleanup
}

// New uses a separate, long-lived client for the watch.
func New(jobs, watch batchclient.JobInterface, secrets coreclient.SecretInterface, leases coordination.LeaseInterface, template *Template, cleanup vcs.CredentialCleanup) *Runner {
	return &Runner{names: vcs.OwnerNames(), leases: leases, jobs: jobs, watch: watch, secrets: secrets, template: template, cleanup: cleanup}
}

type state int

const (
	stateQueued state = iota
	stateRunning
	stateFinished
)

func jobState(job *batchv1.Job) (state, *batchv1.JobCondition) {
	for i := range job.Status.Conditions {
		c := &job.Status.Conditions[i]
		if c.Status == corev1.ConditionTrue && (c.Type == batchv1.JobComplete || c.Type == batchv1.JobFailed) {
			return stateFinished, c
		}
	}
	if job.Spec.Suspend != nil && *job.Spec.Suspend {
		return stateQueued, nil
	}
	return stateRunning, nil
}

// CheckAPI verifies that this replica can read the queue without reconciling it.
func (q *Runner) CheckAPI(ctx context.Context) error {
	_, err := q.jobs.List(ctx, metav1.ListOptions{Limit: 1})
	return err
}

func (q *Runner) list(ctx context.Context, selector string) ([]batchv1.Job, map[string]bool, error) {
	labels := managedSelector
	if selector != "" {
		labels += "," + selector
	}
	list, err := q.jobs.List(ctx, metav1.ListOptions{LabelSelector: labels})
	if err != nil {
		return nil, nil, fmt.Errorf("list Jobs: %w", err)
	}
	var damaged map[string]bool
	for i := range list.Items {
		j := &list.Items[i]
		if err := q.checkJob(j); err != nil {
			if !errors.Is(err, errMalformed) {
				return nil, nil, fmt.Errorf("validate Job %s: %w", j.Name, err)
			}
			slog.WarnContext(ctx, "Ignoring malformed Job", "job", j.Name)
			if damaged == nil {
				damaged = make(map[string]bool)
			}
			damaged[j.Name] = true
		}
	}
	return list.Items, damaged, nil
}

func (q *Runner) patch(ctx context.Context, job *batchv1.Job, annotations map[string]string, spec map[string]any) (*batchv1.Job, error) {
	patch := map[string]any{"metadata": map[string]any{"uid": job.UID, "resourceVersion": job.ResourceVersion, "annotations": annotations}}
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

func (q *Runner) annotate(ctx context.Context, job *batchv1.Job, key, value string) error {
	_, err := q.patch(ctx, job, map[string]string{key: value}, nil)
	return err
}

func describe(j *batchv1.Job) job.Run {
	state, condition := jobState(j)
	status := j.Annotations[annotationSettled]
	run := job.Run{
		ID: string(j.UID), Name: j.Name, Repository: j.Annotations[annotationRepository],
		Rerun:   queue.Trigger(j.Annotations[annotationRerun]),
		Settled: status == annotationOn, CleanupPending: status == cleanupPending,
		Reference: j,
	}
	if j.Status.StartTime != nil {
		run.StartedAt = j.Status.StartTime.Time
	}
	run.Key = j.Labels[labelRepository]
	run.Trigger = queue.Trigger(j.Annotations[annotationTrigger])
	switch state {
	case stateQueued:
		run.State = queue.Waiting
		queuedAt, err := time.Parse(time.RFC3339Nano, j.Annotations[annotationQueuedAt])
		if err != nil {
			queuedAt = j.CreationTimestamp.Time
		}
		run.QueuedAt = queuedAt
	case stateRunning:
		run.State = queue.Running
	case stateFinished:
		run.State = queue.Finished
		run.PendingRerun = status == "" && run.Rerun != ""
		run.Failed = condition.Type == batchv1.JobFailed
		run.FinishedAt = condition.LastTransitionTime.Time
		if !run.Failed && !j.Status.CompletionTime.IsZero() {
			run.FinishedAt = j.Status.CompletionTime.Time
		}
	}
	describeRetry(j, &run)
	return run
}

func (q *Runner) observed(run job.Run) (*batchv1.Job, error) {
	j, ok := run.Reference.(*batchv1.Job)
	if !ok || j == nil || string(j.UID) != run.ID || j.Name != run.Name {
		return nil, fmt.Errorf("missing observation of Job %s", run.Name)
	}
	return j, q.checkJob(j)
}

// List reads an authoritative snapshot without caching it.
func (q *Runner) List(ctx context.Context) ([]job.Run, error) {
	if q.cursor == nil {
		if err := q.recoverStarts(ctx); err != nil {
			return nil, err
		}
	}
	jobs, damaged, err := q.list(ctx, "")
	if err != nil {
		return nil, err
	}
	runs := make([]job.Run, 0, len(jobs))
	for i := range jobs {
		run := describe(&jobs[i])
		if damaged[run.Name] {
			if run.State != queue.Running {
				continue
			}
			run.Reference = nil
		}
		runs = append(runs, run)
	}
	return runs, nil
}
