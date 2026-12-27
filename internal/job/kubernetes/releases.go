package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
)

const (
	releaseName = "renovate-server-revocations"
	releaseKey  = "pending.json"
)

type releaseEntry struct {
	Value     string `json:"value"`
	ExpiresBy string `json:"expires_by"`
}

// PendingReleases includes expired credentials until the next update.
func (q *Runner) PendingReleases(ctx context.Context) ([]vcs.Credential, error) {
	_, pending, err := q.readReleases(ctx)
	return pending, err
}

func (q *Runner) readReleases(ctx context.Context) (*corev1.Secret, []vcs.Credential, error) {
	s, err := q.secrets.Get(ctx, releaseName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, errors.New("read revocation Secret")
	}
	if !q.matches(s.Labels) {
		return nil, nil, errForeign
	}
	if s.Name != releaseName || s.Labels[labelManagedBy] != managedBy || len(s.OwnerReferences) != 0 {
		return nil, nil, errors.New("unexpected revocation Secret owner")
	}
	if s.Type != corev1.SecretTypeOpaque || s.DeletionTimestamp != nil || len(s.Data) != 1 {
		return nil, nil, errors.New("unexpected revocation Secret state")
	}
	data := s.Data[releaseKey]
	var entries []releaseEntry
	if len(data) > corev1.MaxSecretSize || json.Unmarshal(data, &entries) != nil || entries == nil {
		return nil, nil, errors.New("invalid revocation Secret")
	}
	canonical, err := json.Marshal(entries)
	if err != nil || !bytes.Equal(data, canonical) {
		return nil, nil, errors.New("unexpected revocation data")
	}
	pending := make([]vcs.Credential, len(entries))
	for i, entry := range entries {
		pending[i] = vcs.Credential{Value: entry.Value, ExpiresBy: entry.ExpiresBy}
		if _, err := releaseExpiry(pending[i]); err != nil {
			return nil, nil, err
		}
	}
	return s, pending, nil
}

func releaseExpiry(c vcs.Credential) (time.Time, error) {
	expires, err := time.Parse(time.RFC3339Nano, c.ExpiresBy)
	if err != nil || c.Value == "" || !utf8.ValidString(c.Value) {
		return time.Time{}, errors.New("invalid revocation credential")
	}
	return expires, nil
}

// UpdateReleases merges outstanding credentials and forgets completed and expired ones.
func (q *Runner) UpdateReleases(ctx context.Context, add, remove []vcs.Credential) error {
	err := wait.ExponentialBackoffWithContext(ctx, retry.DefaultRetry, func(ctx context.Context) (bool, error) {
		err := q.updateReleases(ctx, add, remove)
		if apierrors.IsAlreadyExists(err) || apierrors.IsConflict(err) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil {
		return errors.New("update revocation Secret")
	}
	return nil
}

func (q *Runner) updateReleases(ctx context.Context, add, remove []vcs.Credential) error {
	s, entries, err := q.readReleases(ctx)
	if err != nil {
		return err
	}
	seen := make(map[vcs.Credential]bool)
	for _, c := range remove {
		if _, err := releaseExpiry(c); err != nil {
			return err
		}
		seen[c] = true
	}
	next := make([]releaseEntry, 0, len(entries))
	now := time.Now()
	for _, c := range append(entries, add...) {
		expires, err := releaseExpiry(c)
		if err != nil {
			return err
		}
		if !seen[c] && expires.After(now) {
			next = append(next, releaseEntry{Value: c.Value, ExpiresBy: c.ExpiresBy})
			seen[c] = true
		}
	}
	data, err := json.Marshal(next)
	if err != nil || len(data) > corev1.MaxSecretSize {
		return errors.New("encode revocations")
	}
	if s == nil {
		if len(next) == 0 {
			return nil
		}
		s = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: releaseName, Labels: map[string]string{labelManagedBy: managedBy}},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{releaseKey: data},
		}
		q.stamp(s.Labels)
		_, err = q.secrets.Create(ctx, s, metav1.CreateOptions{})
	} else {
		if bytes.Equal(s.Data[releaseKey], data) {
			return nil
		}
		q.stamp(s.Labels)
		s.Data[releaseKey] = data
		_, err = q.secrets.Update(ctx, s, metav1.UpdateOptions{})
	}
	return err
}
