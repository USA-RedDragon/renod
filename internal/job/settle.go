package job

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	annotationOn   = "true"
	cleanupPending = "cleanup-pending"
)

func (q *Queue) cleanup(ctx context.Context, job *batchv1.Job, deadline time.Time) error {
	secret, err := q.readToken(ctx, job)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get Secret %s: %w", job.Name, err)
	}
	return q.removeToken(ctx, secret, deadline)
}

func (q *Queue) settle(ctx context.Context, name string, deadline time.Time) error {
	job, err := q.jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get Job %s: %w", name, err)
	}
	s, condition := jobState(job)
	settled := job.Annotations[annotationSettled]
	if s != stateFinished || settled == annotationOn {
		return nil
	}
	cleanupErr := q.cleanup(ctx, job, deadline)
	if cleanupErr != nil {
		q.retryAt[job.UID] = time.Now().Add(startBackoff)
		if settled == cleanupPending {
			return cleanupErr
		}
	}
	if err := q.lock(ctx); err != nil {
		return err
	}
	defer q.unlock()
	if settled == "" {
		if rerun := queue.Trigger(job.Annotations[annotationRerun]); rerun != "" {
			if _, err := q.enqueueLocked(ctx, job.Annotations[annotationRepository], rerun, job); err != nil {
				return errors.Join(cleanupErr, err)
			}
		}
	}
	return errors.Join(cleanupErr, q.markSettled(ctx, job, condition, cleanupErr != nil))
}

// A failed cleanup must leave the Secret reachable without replaying a rerun.
func (q *Queue) markSettled(ctx context.Context, job *batchv1.Job, condition batchv1.JobConditionType, pending bool) error {
	status := annotationOn
	var spec map[string]any
	if pending {
		status = cleanupPending
	} else if value := job.Annotations[annotationTTL]; value != "" {
		ttl, err := strconv.ParseInt(value, 10, 32)
		if err != nil {
			return fmt.Errorf("parse TTL of Job %s: %w", job.Name, err)
		}
		spec = map[string]any{"ttlSecondsAfterFinished": ttl}
	}
	if _, err := q.patch(ctx, job, map[string]string{annotationSettled: status}, spec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	if job.Annotations[annotationSettled] != "" {
		return nil
	}
	result := "success"
	if condition == batchv1.JobFailed {
		result = "failure"
	}
	q.metrics.RunsFinished.WithLabelValues(result).Inc()
	slog.Info("Run finished", "repository", job.Annotations[annotationRepository], "job", job.Name, "result", result)
	return nil
}
