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

const startTimeout = 3 * time.Second

// Start publishes the credential before starting the observed run.
func (q *Runner) Start(ctx context.Context, run jobs.Run, token vcs.Credential) (jobs.Run, bool, error) {
	job, err := q.observed(run)
	if err != nil {
		q.cleanup.Discard(ctx, token)
		return jobs.Run{}, false, err
	}
	if ctx.Err() != nil {
		q.cleanup.Discard(ctx, token)
		return jobs.Run{}, false, ctx.Err()
	}
	if err := q.advance(ctx, q.cursor, run); err != nil {
		q.cleanup.Discard(ctx, token)
		return jobs.Run{}, false, err
	}
	secret := tokenSecret(job, token)
	q.stamp(secret.Labels)
	stored, err := q.secrets.Create(ctx, secret, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		stored, err = q.replaceToken(ctx, job, secret)
	}
	if err != nil {
		q.cleanup.Discard(ctx, token)
		if errors.Is(err, jobs.ErrStartUnknown) {
			return jobs.Run{}, false, jobs.ErrStartUnknown
		}
		return jobs.Run{}, false, fmt.Errorf("could not store the token of Job %s", job.Name)
	}
	result, count, err := q.resume(ctx, job, stored)
	if errors.Is(err, jobs.ErrStartUnknown) {
		q.cursor = nil
	}
	return result, count, err
}

func (q *Runner) resume(ctx context.Context, job *batchv1.Job, stored *corev1.Secret) (jobs.Run, bool, error) {
	// Keep the TTL controller from deleting rerun requests during an outage.
	annotations := map[string]string{}
	if ttl := job.Spec.TTLSecondsAfterFinished; ttl != nil {
		annotations[annotationTTL] = fmt.Sprint(*ttl)
	}
	spec := map[string]any{"suspend": false, "ttlSecondsAfterFinished": nil}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return jobs.Run{}, false, err
		}
		startCtx, cancel := context.WithTimeout(ctx, startTimeout)
		updated, err := q.patch(startCtx, job, annotations, spec)
		cancel()
		if err == nil {
			return describe(updated), true, nil
		}
		current, readErr := q.jobs.Get(ctx, job.Name, metav1.GetOptions{})
		if readErr != nil || current.UID != job.UID {
			return jobs.Run{}, false, errors.Join(jobs.ErrStartUnknown, err, readErr)
		}
		invalid := q.checkJob(current)
		if state, _ := jobState(current); state != stateQueued {
			if invalid != nil {
				return jobs.Run{}, false, errors.Join(jobs.ErrStartUnknown, invalid, err)
			}
			return describe(current), !apierrors.IsConflict(err), nil
		}
		if current.Annotations[annotationAttempt] != job.Annotations[annotationAttempt] {
			return jobs.Run{}, false, errors.Join(jobs.ErrStartUnknown, err)
		}
		// The Job controller can add a Suspended condition while we mint the token.
		if invalid == nil && apierrors.IsConflict(err) && attempt == 0 {
			job = current
			continue
		}
		return jobs.Run{}, false, q.rejectedStart(ctx, stored, err, invalid)
	}
}

func (q *Runner) rejectedStart(ctx context.Context, stored *corev1.Secret, err, invalid error) error {
	// A transport error may still be in flight. Only remove a token we
	// wrote when the API server definitively rejected the start.
	if !apierrors.IsForbidden(err) && !apierrors.IsInvalid(err) && !apierrors.IsUnauthorized(err) && !apierrors.IsConflict(err) {
		return errors.Join(jobs.ErrStartUnknown, err, invalid)
	}
	if invalid != nil {
		// An isolated Job will never be retried. Transfer revocation retries to the issuer.
		q.cleanup.Discard(ctx, storedCredential(stored))
		if errors.Is(invalid, ErrForeign) {
			invalid = errors.Join(jobs.ErrStartUnknown, invalid)
		}
		return errors.Join(err, invalid, q.deleteToken(ctx, stored))
	}
	return errors.Join(err, q.removeToken(ctx, stored, time.Now().Add(jobs.CleanupBudget)))
}
