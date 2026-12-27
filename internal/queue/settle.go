package queue

import (
	"context"
	"fmt"
	"log/slog"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const annotationOn = "true"

// settle handles a finished Job once: it queues the requested rerun, deletes
// the token and counts the result.
func (q *Queue) settle(ctx context.Context, name string) error {
	if err := q.lock(ctx); err != nil {
		return err
	}
	defer q.unlock()
	job, err := q.jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get Job %s: %w", name, err)
	}
	_, condition := jobState(job)
	repository := job.Annotations[annotationRepository]
	if rerun := Trigger(job.Annotations[annotationRerun]); rerun != "" {
		if _, err := q.enqueueLocked(ctx, repository, rerun); err != nil {
			return err
		}
	}
	if err := q.secrets.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Secret %s: %w", name, err)
	}
	if err := q.annotate(ctx, name, annotationSettled, annotationOn); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	result := "success"
	if condition == batchv1.JobFailed {
		result = "failure"
	}
	q.metrics.RunsFinished.WithLabelValues(result).Inc()
	slog.Info("Run finished", "repository", repository, "job", name, "result", result)
	return nil
}
