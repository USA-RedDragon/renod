package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"time"

	jobs "github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (q *Runner) readToken(ctx context.Context, job *batchv1.Job) (*corev1.Secret, error) {
	secret, err := q.secrets.Get(ctx, job.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if !q.matches(secret.Labels) {
		return nil, ErrForeign
	}
	if secret.Labels[labelManagedBy] != managedBy || len(secret.OwnerReferences) != 1 {
		return nil, fmt.Errorf("unexpected Secret %s", job.Name)
	}
	owner := secret.OwnerReferences[0]
	if owner.APIVersion != jobAPIVersion || owner.Kind != jobKind || owner.UID != job.UID || owner.Name != job.Name {
		return nil, fmt.Errorf("unexpected owner of Secret %s", job.Name)
	}
	return secret, nil
}

func (q *Runner) removeToken(ctx context.Context, secret *corev1.Secret, deadline time.Time) error {
	credential := storedCredential(secret)
	if credential.Value != "" {
		revokeCtx, cancel := context.WithDeadline(ctx, deadline)
		err := q.cleanup.Release(revokeCtx, credential)
		cancel()
		if err != nil {
			return fmt.Errorf("revoke token of Job %s: %w", secret.Name, err)
		}
	}
	return q.deleteToken(ctx, secret)
}

func (q *Runner) deleteToken(ctx context.Context, secret *corev1.Secret) error {
	opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &secret.UID, ResourceVersion: &secret.ResourceVersion}}
	if err := q.secrets.Delete(ctx, secret.Name, opts); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Secret %s: %w", secret.Name, err)
	}
	return nil
}

func (q *Runner) replaceToken(ctx context.Context, job *batchv1.Job, secret *corev1.Secret) (*corev1.Secret, error) {
	previous, err := q.readToken(ctx, job)
	if err != nil {
		return nil, err
	}
	// Advance the suspended Job's version before replacing the Secret. Any
	// late unsuspend must now conflict, even after a leadership change.
	fenced, err := q.patch(ctx, job, map[string]string{annotationAttempt: job.ResourceVersion}, nil)
	if err != nil {
		return nil, errors.Join(jobs.ErrStartUnknown, err)
	}
	*job = *fenced
	secret.ResourceVersion = previous.ResourceVersion
	secret.UID = previous.UID
	if old := string(previous.Data[tokenKey]); old != "" && old != string(secret.Data[tokenKey]) {
		q.cleanup.Discard(ctx, storedCredential(previous))
	}
	return q.secrets.Update(ctx, secret, metav1.UpdateOptions{})
}

// Drop fences a missing repository before handing back any stored credential.
func (q *Runner) Drop(ctx context.Context, run jobs.Run) error {
	job, err := q.observed(run)
	if err != nil {
		return err
	}
	secret, err := q.readToken(ctx, job)
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("read Secret %s: %w", job.Name, err)
	}
	policy := metav1.DeletePropagationBackground
	if err := q.jobs.Delete(ctx, job.Name, metav1.DeleteOptions{PropagationPolicy: &policy, Preconditions: &metav1.Preconditions{UID: &job.UID, ResourceVersion: &job.ResourceVersion}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Job %s: %w", job.Name, err)
	}
	if secret != nil && len(secret.Data[tokenKey]) != 0 {
		q.cleanup.Discard(ctx, storedCredential(secret))
	}
	return nil
}

func storedCredential(secret *corev1.Secret) vcs.Credential {
	return vcs.Credential{Value: string(secret.Data[tokenKey]), ExpiresBy: secret.Annotations[annotationExpiry]}
}
