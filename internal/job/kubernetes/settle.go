package kubernetes

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	annotationOn   = "true"
	cleanupPending = "cleanup-pending"
)

// Cleanup releases a completed run's credential before deleting its Secret.
func (q *Runner) Cleanup(ctx context.Context, run job.Run, deadline time.Time) error {
	job, err := q.observed(run)
	if err != nil {
		return err
	}
	secret, err := q.readToken(ctx, job)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get Secret %s: %w", job.Name, err)
	}
	return q.removeToken(ctx, secret, deadline)
}

// Finished refreshes the completion and its latest rerun request.
func (q *Runner) Finished(ctx context.Context, name string) (job.Run, bool, error) {
	j, err := q.jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return job.Run{}, false, nil
	}
	if err != nil {
		return job.Run{}, false, fmt.Errorf("get Job %s: %w", name, err)
	}
	if err := q.checkJob(j); err != nil {
		return job.Run{}, false, err
	}
	run := describe(j)
	return run, run.State == queue.Finished && !run.Settled, nil
}

// Settle keeps a failed cleanup reachable without replaying a rerun.
func (q *Runner) Settle(ctx context.Context, run job.Run, pending bool) (bool, error) {
	job, err := q.observed(run)
	if err != nil {
		return false, err
	}
	status := annotationOn
	var spec map[string]any
	if pending {
		status = cleanupPending
	} else if value := job.Annotations[annotationTTL]; value != "" {
		ttl, err := strconv.ParseInt(value, 10, 32)
		if err != nil {
			return false, fmt.Errorf("parse TTL of Job %s: %w", job.Name, err)
		}
		spec = map[string]any{"ttlSecondsAfterFinished": ttl}
	}
	if _, err := q.patch(ctx, job, map[string]string{annotationSettled: status}, spec); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return job.Annotations[annotationSettled] == "", nil
}
