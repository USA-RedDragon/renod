package queue

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const annotationOn = "true"

// settle handles a finished Job once: it deletes the token, queues the
// requested rerun and counts the result.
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
	s, condition := jobState(job)
	if s != stateFinished || job.Annotations[annotationSettled] != "" {
		return nil
	}
	repository := job.Annotations[annotationRepository]
	if err := q.secrets.Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Secret %s: %w", name, err)
	}
	if rerun := Trigger(job.Annotations[annotationRerun]); rerun != "" {
		if _, err := q.enqueueLocked(ctx, repository, rerun, job); err != nil {
			return err
		}
	}
	patch := map[string]any{"metadata": map[string]any{"resourceVersion": job.ResourceVersion, "annotations": map[string]string{annotationSettled: annotationOn}}}
	if value := job.Annotations[annotationTTL]; value != "" {
		ttl, err := strconv.ParseInt(value, 10, 32)
		if err != nil {
			return fmt.Errorf("parse TTL of Job %s: %w", name, err)
		}
		patch["spec"] = map[string]any{"ttlSecondsAfterFinished": ttl}
	}
	if _, err := q.patch(ctx, name, patch); err != nil {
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
