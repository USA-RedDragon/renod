package kubernetes

import (
	"context"
	"errors"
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
	electionUID = "renovate-server/election-uid"
)

// BeginTerm invalidates the previous dispatch plan before this replica resumes reconciliation.
func (q *Runner) BeginTerm(identity string) {
	q.identity = identity
	q.cursor = nil
}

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
	if q.identity == "" {
		if err := q.fencePending(ctx, cursor); err != nil {
			return err
		}
		q.cursor = cursor
		return nil
	}
	election, err := q.leases.Get(ctx, managedBy, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("read election for dispatch: %w", err)
	}
	if election.Spec.HolderIdentity == nil || *election.Spec.HolderIdentity != q.identity || election.Spec.LeaseTransitions == nil || election.UID == "" {
		return fmt.Errorf("cannot confirm leadership of %s", q.identity)
	}
	if contiguous(cursor, election) {
		err = q.fencePending(ctx, cursor)
	} else {
		err = q.fenceLegacy(ctx)
	}
	if err != nil {
		return err
	}
	cursor.Spec.HolderIdentity = election.Spec.HolderIdentity
	cursor.Spec.LeaseTransitions = election.Spec.LeaseTransitions
	setAll(&cursor.Annotations, map[string]string{electionUID: string(election.UID)})
	return q.advance(ctx, cursor, job.Run{})
}

func contiguous(cursor, election *coordinationv1.Lease) bool {
	if cursor.Annotations[electionUID] != string(election.UID) || cursor.Spec.LeaseTransitions == nil || cursor.Spec.HolderIdentity == nil {
		return false
	}
	previous, current := *cursor.Spec.LeaseTransitions, *election.Spec.LeaseTransitions
	return current == previous+1 || current == previous && *cursor.Spec.HolderIdentity == *election.Spec.HolderIdentity
}

func (q *Runner) fencePending(ctx context.Context, cursor *coordinationv1.Lease) error {
	name := cursor.Annotations[pendingName]
	if name == "" {
		return nil
	}
	j, err := q.jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read pending Job: %w", err)
	}
	if string(j.UID) != cursor.Annotations[pendingUID] {
		return nil
	}
	return q.fence(ctx, j)
}

// A skipped term might have run a version that did not record its starts.
// Publish the new term only after every old observation is unusable.
func (q *Runner) fenceLegacy(ctx context.Context) error {
	jobs, _, err := q.list(ctx, "")
	if err != nil {
		return err
	}
	for i := range jobs {
		if err := q.fence(ctx, &jobs[i]); err != nil {
			return err
		}
	}
	return nil
}

func (q *Runner) fence(ctx context.Context, j *batchv1.Job) error {
	for attempt := 0; ; attempt++ {
		if err := q.checkJob(j); err != nil {
			if errors.Is(err, errMalformed) {
				return nil
			}
			return fmt.Errorf("fence Job %s: %w", j.Name, err)
		}
		if state, _ := jobState(j); state != stateQueued {
			return nil
		}
		_, err := q.patch(ctx, j, map[string]string{annotationAttempt: j.ResourceVersion}, nil)
		if !apierrors.IsConflict(err) || attempt != 0 {
			return err
		}
		current, err := q.jobs.Get(ctx, j.Name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("refresh pending Job: %w", err)
		}
		if current.UID != j.UID {
			return nil
		}
		j = current
	}
}

func (q *Runner) advance(ctx context.Context, cursor *coordinationv1.Lease, run job.Run) error {
	if cursor == nil {
		return job.ErrStartUnknown
	}
	setAll(&cursor.Annotations, map[string]string{pendingName: run.Name, pendingUID: run.ID, annotationAttempt: string(uuid.NewUUID())})
	updated, err := q.leases.Update(ctx, cursor, metav1.UpdateOptions{})
	if err != nil {
		q.cursor = nil
		return fmt.Errorf("advance start cursor: %w: %w", job.ErrStartUnknown, err)
	}
	q.cursor = updated
	return nil
}
