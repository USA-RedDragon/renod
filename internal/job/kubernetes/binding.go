package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	bindingName    = "renovate-server-provider"
	labelInstance  = "renovate-server/instance"
	labelPrincipal = "renovate-server/principal"
)

var errForeign = errors.New("queue belongs to a different provider, endpoint or principal; drain the old deployment or use a separate namespace")

// Bind pins this namespace before the first use of the runner. A manual client
// without an authenticated principal can only join an already bound namespace.
func (q *Runner) Bind(ctx context.Context, b vcs.Binding, names vcs.Names) error {
	q.binding = b
	q.canonical = names.Canonical
	s, err := q.secrets.Get(ctx, bindingName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) && b.Principal != "" {
		if _, err := q.list(ctx, ""); err != nil {
			return err
		}
		if _, _, err := q.readReleases(ctx); err != nil {
			return err
		}
		immutable := true
		s, err = q.secrets.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: bindingName, Labels: map[string]string{labelManagedBy: managedBy}},
			Immutable:  &immutable, Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{"instance": []byte(b.Instance), "principal": []byte(b.Principal)},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			s, err = q.secrets.Get(ctx, bindingName, metav1.GetOptions{})
		}
	}
	if err != nil {
		return fmt.Errorf("open provider binding: %w", err)
	}
	principal := string(s.Data["principal"])
	if s.Immutable == nil || !*s.Immutable || s.DeletionTimestamp != nil || s.Labels[labelManagedBy] != managedBy || string(s.Data["instance"]) != b.Instance || principal == "" || (b.Principal != "" && principal != b.Principal) {
		return errForeign
	}
	q.binding.Principal = principal
	return nil
}

func (q *Runner) stamp(labels map[string]string) {
	if q.binding.Instance != "" {
		labels[labelInstance] = q.binding.Instance
		labels[labelPrincipal] = q.binding.Principal
	}
}

func (q *Runner) matches(labels map[string]string) bool {
	instance, principal := labels[labelInstance], labels[labelPrincipal]
	if instance == "" && principal == "" {
		return q.binding.Instance == "" || q.binding.AdoptLegacy
	}
	return instance == q.binding.Instance && principal == q.binding.Principal
}

func (q *Runner) checkJob(j *batchv1.Job) error {
	if !q.matches(j.Labels) {
		return errForeign
	}
	if q.binding.Instance == "" {
		return nil
	}
	i := renovateContainer(j)
	repo := j.Annotations[annotationRepository]
	if i < 0 || j.Labels[labelRepository] != repositoryHash(q.canonical(repo)) {
		return errForeign
	}
	p := q.template.platform
	var platform, endpoint, repository int
	for _, env := range j.Spec.Template.Spec.Containers[i].Env {
		switch env.Name {
		case "RENOVATE_PLATFORM":
			if env.Value != p.Name {
				return errForeign
			}
			platform++
		case endpointVariable:
			if strings.TrimRight(env.Value, "/") != strings.TrimRight(p.Endpoint, "/") {
				return errForeign
			}
			endpoint++
		case "RENOVATE_REPOSITORIES":
			if env.Value != repo {
				return errForeign
			}
			repository++
		}
	}
	if platform != 1 || endpoint != 1 || repository != 1 {
		return errForeign
	}
	return nil
}
