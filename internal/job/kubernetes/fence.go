package kubernetes

import (
	"context"
	"fmt"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	batchv1 "k8s.io/api/batch/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
)

const (
	cursorName  = "renovate-server-start"
	pendingName = "renovate-server/pending-job"
	pendingUID  = "renovate-server/pending-uid"
)

// Only one start can be outstanding. Its Job must be fenced before a fresh
// count, and advancing the cursor must invalidate every older dispatch plan.
func (q *Runner) recoverStarts(ctx context.Context) error {
	cursor, err := q.leases.Get(ctx, cursorName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		cursor = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: cursorName}}
		cursor, err = q.leases.Create(ctx, cursor, metav1.CreateOptions{})
	}
	if err != nil {
		return fmt.Errorf("read start cursor: %w", err)
	}
	if name := cursor.Annotations[pendingName]; name != "" {
		j, err := q.jobs.Get(ctx, name, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("read pending Job: %w", err)
		}
		if err == nil && string(j.UID) == cursor.Annotations[pendingUID] {
			if err := q.fence(ctx, j); err != nil {
				return err
			}
		}
	}
	q.cursor = cursor
	return nil
}

func (q *Runner) fence(ctx context.Context, j *batchv1.Job) error {
	if state, _ := jobState(j); state != stateQueued {
		return nil
	}
	_, err := q.patch(ctx, j, map[string]string{annotationAttempt: j.ResourceVersion}, nil)
	return err
}

func (q *Runner) reserve(ctx context.Context, run job.Run) error {
	if q.cursor == nil {
		return job.ErrStartUnknown
	}
	cursor := q.cursor.DeepCopy()
	setAll(&cursor.Annotations, map[string]string{pendingName: run.Name, pendingUID: run.ID, annotationAttempt: string(uuid.NewUUID())})
	updated, err := q.leases.Update(ctx, cursor, metav1.UpdateOptions{})
	if err != nil {
		q.cursor = nil
		return fmt.Errorf("advance start cursor: %w: %w", job.ErrStartUnknown, err)
	}
	q.cursor = updated
	return nil
}
